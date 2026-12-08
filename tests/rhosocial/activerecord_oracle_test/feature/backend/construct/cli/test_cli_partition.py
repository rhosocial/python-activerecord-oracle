# tests/rhosocial/activerecord_oracle_test/feature/backend/construct/cli/test_cli_partition.py
"""Offline tests for Oracle's ``partition`` backend CLI adapter.

No driver, session or network is involved: ``open_backend`` is replaced with a
fake that exposes an adapted :class:`OracleDialect`, an introspector with no
partition state, and an ``execute`` recorder. The shared command, the Oracle
adapter and every expression node are the real production objects.
"""

from __future__ import annotations

import argparse
import io
import json
from types import SimpleNamespace

import pytest
from rhosocial.activerecord.backend.cli import partition as partition_cli
from rhosocial.activerecord.backend.expression.objects import Table
from rhosocial.activerecord.backend.suggestion import PartitionStrategy

from rhosocial.activerecord.backend.impl.oracle.cli import partition as oracle_partition
from rhosocial.activerecord.backend.impl.oracle.dialect import OracleDialect
from rhosocial.activerecord.backend.impl.oracle.expression.query_parts.partition import (
    OraclePartitionValue,
)


class FakeBackend:
    """The smallest connected backend the shared command actually reads."""

    def __init__(self, dialect: OracleDialect):
        self.dialect = dialect
        self.executed = []
        self.disconnected = False
        self.introspector = SimpleNamespace(
            clear_cache=lambda: None,
            get_partition_state=lambda *args, **kwargs: None,
        )

    def introspect_and_adapt(self) -> None:
        """The dialect is already adapted to the version the test chose."""

    def execute(self, sql, params=()):
        self.executed.append((sql, params))

    def disconnect(self) -> None:
        self.disconnected = True


@pytest.fixture
def backend(monkeypatch):
    backend = FakeBackend(OracleDialect(version=(19, 0, 0)))
    monkeypatch.setattr(
        oracle_partition.OraclePartitionCliAdapter,
        "open_backend",
        lambda self, args: backend,
    )
    return backend


@pytest.fixture
def parser(backend):
    root = argparse.ArgumentParser()
    subparsers = root.add_subparsers(dest="command", required=True)
    oracle_partition.create_parser(subparsers)
    return root


def _run(parser, argv):
    args = parser.parse_args(argv)
    out = io.StringIO()
    code = partition_cli.run(args, oracle_partition.OraclePartitionCliAdapter(), out=out)
    return code, out.getvalue()


# ---------------------------------------------------------------------------
# Registration
# ---------------------------------------------------------------------------


def test_partition_is_registered_in_the_oracle_cli():
    from rhosocial.activerecord.backend.impl.oracle import __main__ as oracle_main
    from rhosocial.activerecord.backend.impl.oracle.cli import COMMAND_NAMES

    assert "partition" in COMMAND_NAMES
    status = oracle_main.parse_args(["partition", "status"])
    assert status.partition_command == "status"
    interval = oracle_main.parse_args(
        ["partition", "interval", "--key", "created_at", "--interval", "1 MONTH"]
    )
    assert interval.partition_command == "interval"


# ---------------------------------------------------------------------------
# Shared verbs through the Oracle adapter
# ---------------------------------------------------------------------------


def test_status_lists_every_operation(parser):
    code, output = _run(parser, ["partition", "status"])
    assert code == partition_cli.EXIT_ACTION
    assert "dialect: Oracle" in output
    for operation in partition_cli.PartitionOperation:
        assert operation.value in output


def test_add_plan_is_valued(parser):
    code, output = _run(
        parser,
        [
            "partition",
            "plan",
            "--table",
            "events",
            "--op",
            "add",
            "--strategy",
            "RANGE",
            "--definition",
            "p_2024=MAXVALUE",
        ],
    )
    assert code == partition_cli.EXIT_ACTION
    assert "add: satisfied / valued" in output
    assert "ALTER TABLE" in output
    assert "ADD PARTITION" in output
    assert "MAXVALUE" in output


def test_sub_add_is_structurally_absent(parser):
    code, output = _run(
        parser,
        [
            "partition",
            "plan",
            "--table",
            "events",
            "--op",
            "sub_add",
            "--strategy",
            "RANGE",
        ],
    )
    assert code == partition_cli.EXIT_ABSENT
    assert "structurally absent" in output


def test_json_plan_keeps_the_shared_envelope(parser):
    code, output = _run(
        parser,
        [
            "partition",
            "plan",
            "--table",
            "events",
            "--op",
            "add",
            "--strategy",
            "RANGE",
            "--definition",
            "p_2024=MAXVALUE",
            "--format",
            "json",
        ],
    )
    assert code == partition_cli.EXIT_ACTION
    payload = json.loads(output)
    assert payload["operation"] == "add"
    assert payload["table"] == "events"
    assert payload["implemented"] is True
    assert payload["status"] == "satisfied"
    assert payload["state"] == "valued"
    assert payload["sql"] and "ALTER TABLE" in payload["sql"][0]["sql"]
    assert payload["sql"][0]["params"] == []


def test_apply_without_yes_executes_nothing(parser, backend):
    args = parser.parse_args(
        [
            "partition",
            "apply",
            "--table",
            "events",
            "--op",
            "add",
            "--strategy",
            "RANGE",
            "--definition",
            "p_2024=MAXVALUE",
        ]
    )
    with pytest.raises(SystemExit) as exc:
        oracle_partition.handle(args)
    assert exc.value.code == partition_cli.EXIT_USAGE
    assert backend.executed == []


def test_exchange_target_is_a_table_reference(parser):
    code, output = _run(
        parser,
        [
            "partition",
            "plan",
            "--table",
            "events",
            "--op",
            "exchange",
            "--strategy",
            "RANGE",
            "--name",
            "p_2024",
            "--target",
            "stage_events",
        ],
    )
    assert code == partition_cli.EXIT_ACTION
    assert "EXCHANGE PARTITION" in output
    assert "STAGE_EVENTS" in output.upper()


# ---------------------------------------------------------------------------
# Oracle-only verbs
# ---------------------------------------------------------------------------


def test_interval_verb_renders_the_oracle_clause(parser, capsys):
    code = oracle_partition.handle(
        parser.parse_args(
            [
                "partition",
                "interval",
                "--key",
                "created_at",
                "--interval",
                "1 MONTH",
                "--definition",
                "p0=1000",
            ]
        )
    )
    assert code == partition_cli.EXIT_ACTION
    output = capsys.readouterr().out
    assert "PARTITION BY RANGE" in output
    assert "INTERVAL (NUMTOYMINTERVAL(1, 'MONTH'))" in output
    assert "p0" in output.lower()


def test_reference_verb_renders_the_oracle_clause(parser, capsys):
    code = oracle_partition.handle(
        parser.parse_args(["partition", "reference", "--constraint", "fk_orders_customer"])
    )
    assert code == partition_cli.EXIT_ACTION
    output = capsys.readouterr().out.upper()
    assert "PARTITION BY REFERENCE" in output
    assert "FK_ORDERS_CUSTOMER" in output


# ---------------------------------------------------------------------------
# Text -> expression factories
# ---------------------------------------------------------------------------


def test_definition_values_are_oracle_nodes(backend):
    adapter = oracle_partition.OraclePartitionCliAdapter()

    definition = adapter.make_definition(backend.dialect, "p1=100")
    assert isinstance(definition.less_than[0], OraclePartitionValue)
    assert definition.less_than[0].value == 100

    listing = adapter.make_definition(backend.dialect, "p2=(A,B)")
    assert [value.value for value in listing.in_values] == ["A", "B"]

    target = adapter.make_definition(backend.dialect, "owner.stage_events")
    assert isinstance(target, Table)
    assert target.schema_name == "owner"
    assert target.name == "stage_events"


def test_subpartition_text_is_typed(backend):
    adapter = oracle_partition.OraclePartitionCliAdapter()

    subpartition = adapter.make_subpartition(backend.dialect, "HASH:id,region:4")
    assert subpartition.strategy == PartitionStrategy.HASH
    assert subpartition.keys == ("id", "region")
    assert subpartition.count == 4

    with pytest.raises(ValueError):
        adapter.make_subpartition(backend.dialect, "KEY:id:2")
