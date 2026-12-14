# tests/rhosocial/activerecord_oracle_test/feature/backend/construct/cli/test_cli_partition.py
"""Offline tests for Oracle's ``partition`` backend CLI adapter.

No driver, session or network is involved: ``open_backend`` is replaced with a
fake that exposes an adapted :class:`OracleDialect`, an introspector with no
partition state, and an ``execute`` recorder. The shared command, the Oracle
adapter and every expression node are the real production objects.

The operation matrix follows what the adapter advertises: Oracle answers 19 of
the 26 shared operations (the seven ``sub_*`` ones are structurally absent) and
each of them is exercised through ``partition plan``, asserting the exit code
together with the operation/state line or the rendered SQL.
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

#: Operations Oracle's adapter answers, as (argv, operation, SQL fragment).
_VALUED_PLANS = [
    pytest.param(
        [
            "--op",
            "build",
            "--strategy",
            "RANGE",
            "--key",
            "created_at",
            "--definition",
            "p_2024=2024-01-01",
        ],
        "build",
        "PARTITION BY RANGE",
        id="build",
    ),
    pytest.param(
        ["--op", "drop", "--strategy", "RANGE", "--name", "p_2024"],
        "drop",
        "DROP PARTITION",
        id="drop",
    ),
    pytest.param(
        ["--op", "truncate", "--strategy", "RANGE", "--name", "p_2024"],
        "truncate",
        "TRUNCATE PARTITION",
        id="truncate",
    ),
    pytest.param(
        [
            "--op",
            "split",
            "--strategy",
            "RANGE",
            "--source",
            "p_2024",
            "--target",
            "p_2024a=500",
            "--target",
            "p_2024b=MAXVALUE",
        ],
        "split",
        "SPLIT PARTITION",
        id="split",
    ),
    pytest.param(
        [
            "--op",
            "merge",
            "--strategy",
            "RANGE",
            "--name",
            "p1",
            "--name",
            "p2",
            "--target",
            "merged=MAXVALUE",
        ],
        "merge",
        "MERGE PARTITIONS",
        id="merge",
    ),
    pytest.param(
        ["--op", "coalesce", "--strategy", "HASH"],
        "coalesce",
        "COALESCE PARTITION",
        id="coalesce",
    ),
    pytest.param(
        [
            "--op",
            "move",
            "--strategy",
            "RANGE",
            "--name",
            "p_2024",
            "--destination",
            "users_ts",
        ],
        "move",
        "MOVE PARTITION",
        id="move",
    ),
    pytest.param(["--op", "table_drop"], "table_drop", "DROP TABLE", id="table_drop"),
]

#: Operations Oracle answers with a refusal and the alternative it names.
_REFUSED_PLANS = [
    pytest.param(["--op", "detach", "--strategy", "RANGE"], "detach", "exchange", id="detach"),
    pytest.param(["--op", "attach", "--strategy", "RANGE"], "attach", "exchange", id="attach"),
    pytest.param(["--op", "analyze", "--strategy", "RANGE"], "analyze", "check", id="analyze"),
    pytest.param(["--op", "check", "--strategy", "RANGE"], "check", "analyze", id="check"),
    pytest.param(["--op", "optimize", "--strategy", "RANGE"], "optimize", "rebuild", id="optimize"),
    pytest.param(["--op", "rebuild", "--strategy", "RANGE"], "rebuild", "move", id="rebuild"),
    pytest.param(["--op", "repair", "--strategy", "RANGE"], "repair", "check", id="repair"),
    pytest.param(
        ["--op", "remove_partitioning", "--strategy", "RANGE"],
        "remove_partitioning",
        "rebuild",
        id="remove_partitioning",
    ),
]

#: The shared operations Oracle's adapter does not implement at all.
_ABSENT_OPERATIONS = [
    "sub_add",
    "sub_drop",
    "sub_split",
    "sub_merge",
    "sub_move",
    "sub_exchange",
    "sub_coalesce",
]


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
# Registration and advertised matrix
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


def test_status_lists_every_operation(parser):
    code, output = _run(parser, ["partition", "status"])
    assert code == partition_cli.EXIT_ACTION
    assert "dialect: Oracle" in output
    for operation in partition_cli.PartitionOperation:
        assert operation.value in output


def test_status_json_advertises_exactly_the_supported_operations(parser):
    code, output = _run(parser, ["partition", "status", "--format", "json"])
    assert code == partition_cli.EXIT_ACTION
    payload = json.loads(output)
    assert payload["dialect"] == "Oracle"
    assert len(payload["operations"]) == len(partition_cli.PartitionOperation)
    implemented = {row["operation"] for row in payload["operations"] if row["implemented"]}
    assert implemented == {
        "build",
        "add",
        "drop",
        "truncate",
        "detach",
        "attach",
        "exchange",
        "split",
        "merge",
        "coalesce",
        "remove_partitioning",
        "move",
        "analyze",
        "check",
        "optimize",
        "rebuild",
        "repair",
        "retention",
        "table_drop",
    }


# ---------------------------------------------------------------------------
# Shared verbs through the Oracle adapter: valued
# ---------------------------------------------------------------------------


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


@pytest.mark.parametrize(("argv", "operation", "fragment"), _VALUED_PLANS)
def test_supported_operation_plans_are_valued(parser, argv, operation, fragment):
    code, output = _run(parser, ["partition", "plan", "--table", "events", *argv])
    assert code == partition_cli.EXIT_ACTION
    assert f"{operation}: satisfied / valued" in output
    assert fragment in output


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
    assert "exchange: satisfied / valued" in output
    assert "EXCHANGE PARTITION" in output
    assert "STAGE_EVENTS" in output.upper()


# ---------------------------------------------------------------------------
# Shared verbs through the Oracle adapter: no action / refused / absent
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("operation", ["drop", "truncate"])
def test_nameless_drop_and_truncate_are_no_action(parser, operation):
    code, output = _run(
        parser,
        ["partition", "plan", "--table", "events", "--op", operation, "--strategy", "RANGE"],
    )
    assert code == partition_cli.EXIT_NO_ACTION
    assert f"{operation}: satisfied / absent" in output
    assert "SQL:" not in output


@pytest.mark.parametrize(("argv", "operation", "alternative"), _REFUSED_PLANS)
def test_refused_operation_plans_name_their_alternative(parser, argv, operation, alternative):
    code, output = _run(parser, ["partition", "plan", "--table", "events", *argv])
    assert code == partition_cli.EXIT_REFUSED
    assert f"{operation}: refused / absent" in output
    assert f"alternatives: {alternative}" in output


def test_coalesce_refuses_a_non_hash_strategy(parser):
    code, output = _run(
        parser,
        ["partition", "plan", "--table", "events", "--op", "coalesce", "--strategy", "RANGE"],
    )
    assert code == partition_cli.EXIT_REFUSED
    assert "coalesce: refused / absent" in output
    assert "alternatives: rebuild" in output


def test_split_without_two_targets_is_refused(parser):
    code, output = _run(
        parser,
        [
            "partition",
            "plan",
            "--table",
            "events",
            "--op",
            "split",
            "--strategy",
            "RANGE",
            "--source",
            "p_2024",
        ],
    )
    assert code == partition_cli.EXIT_REFUSED
    assert "split: refused / absent" in output


def test_retention_refuses_a_text_cutoff(parser):
    """``--cutoff`` is a plain string, which retention cannot compare as a date."""
    code, output = _run(
        parser,
        [
            "partition",
            "plan",
            "--table",
            "events",
            "--op",
            "retention",
            "--strategy",
            "RANGE",
            "--cutoff",
            "2024-01-01",
            "--definition",
            "p1=2023-01-01",
        ],
    )
    assert code == partition_cli.EXIT_REFUSED
    assert "retention: refused / absent" in output


@pytest.mark.parametrize("operation", _ABSENT_OPERATIONS)
def test_subpartition_operations_are_structurally_absent(parser, operation):
    code, output = _run(
        parser,
        ["partition", "plan", "--table", "events", "--op", operation, "--strategy", "RANGE"],
    )
    assert code == partition_cli.EXIT_ABSENT
    assert "structurally absent" in output


def test_plan_without_strategy_is_a_usage_error(parser):
    code, output = _run(parser, ["partition", "plan", "--table", "events", "--op", "add"])
    assert code == partition_cli.EXIT_USAGE
    assert "no partition strategy" in output


# ---------------------------------------------------------------------------
# JSON output
# ---------------------------------------------------------------------------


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


def test_json_refusal_keeps_the_shared_envelope(parser):
    code, output = _run(
        parser,
        [
            "partition",
            "plan",
            "--table",
            "events",
            "--op",
            "detach",
            "--strategy",
            "RANGE",
            "--format",
            "json",
        ],
    )
    assert code == partition_cli.EXIT_REFUSED
    payload = json.loads(output)
    assert payload["operation"] == "detach"
    assert payload["implemented"] is True
    assert payload["status"] == "refused"
    assert payload["state"] == "absent"
    assert payload["sql"] == []
    assert payload["alternatives"] == ["exchange"]


def test_json_structural_absence_is_reported(parser):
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
            "--format",
            "json",
        ],
    )
    assert code == partition_cli.EXIT_ABSENT
    assert json.loads(output) == {
        "operation": "sub_add",
        "table": "events",
        "implemented": False,
    }


def test_json_no_action_has_no_sql(parser):
    code, output = _run(
        parser,
        [
            "partition",
            "plan",
            "--table",
            "events",
            "--op",
            "drop",
            "--strategy",
            "RANGE",
            "--format",
            "json",
        ],
    )
    assert code == partition_cli.EXIT_NO_ACTION
    payload = json.loads(output)
    assert payload["status"] == "satisfied"
    assert payload["state"] == "absent"
    assert payload["sql"] == []


# ---------------------------------------------------------------------------
# apply
# ---------------------------------------------------------------------------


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


def test_apply_yes_executes_the_valued_chain(parser, backend, capsys):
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
            "--yes",
        ]
    )
    code = oracle_partition.handle(args)
    assert code == partition_cli.EXIT_ACTION
    assert len(backend.executed) == 1
    sql, params = backend.executed[0]
    assert "ALTER TABLE" in sql
    assert "ADD PARTITION" in sql
    assert params == ()
    assert "applied: partitions before=[] after=[]" in capsys.readouterr().out


def test_apply_yes_does_not_execute_a_refused_operation(parser, backend):
    args = parser.parse_args(
        [
            "partition",
            "apply",
            "--table",
            "events",
            "--op",
            "detach",
            "--strategy",
            "RANGE",
            "--yes",
        ]
    )
    with pytest.raises(SystemExit) as exc:
        oracle_partition.handle(args)
    assert exc.value.code == partition_cli.EXIT_REFUSED
    assert backend.executed == []


def test_apply_yes_does_not_execute_a_no_action(parser, backend):
    args = parser.parse_args(
        ["partition", "apply", "--table", "events", "--op", "drop", "--strategy", "RANGE", "--yes"]
    )
    with pytest.raises(SystemExit) as exc:
        oracle_partition.handle(args)
    assert exc.value.code == partition_cli.EXIT_NO_ACTION
    assert backend.executed == []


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
