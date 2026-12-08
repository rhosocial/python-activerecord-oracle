# src/rhosocial/activerecord/backend/impl/oracle/examples/partition_maintenance_regression.py
"""Live regression walkthrough for Oracle's partition-maintenance suggestions.

This example is also an operational check: it connects to a disposable Oracle
database, reads the live partition catalogue, asks every partition suggestion
Oracle implements, and shows the decision each one returns -- the expression
chain to run, the alternatives named by a refusal, or the structural absence of
a decision point.

Run it against a scratch schema (the tables below are created and always removed
by ``--apply``)::

    ORACLE_HOST=127.0.0.1 ORACLE_PORT=1521 ORACLE_DATABASE=FREEPDB1 \
    ORACLE_USER=system ORACLE_PASSWORD=secret \
    python -m rhosocial.activerecord.backend.impl.oracle.examples.partition_maintenance_regression

The default is a dry run: it connects, reads the catalogue, prints each
suggestion's decision and SQL, and executes no DDL. Pass ``--apply`` to create
the scratch tables, execute every valued chain the server supports, and read the
catalogue back after each step. The scratch tables are dropped in either mode.
"""

from __future__ import annotations

import argparse
import os
import sys
from dataclasses import dataclass, field
from datetime import date
from typing import Any, Iterable, List, Optional, Sequence, Tuple

from rhosocial.activerecord.backend.expression import Column
from rhosocial.activerecord.backend.expression.objects import Table
from rhosocial.activerecord.backend.expression.statements import PartitionDefinitionExpression
from rhosocial.activerecord.backend.expression.statements import DropTableStatement
from rhosocial.activerecord.backend.impl.oracle.backend import OracleBackend
from rhosocial.activerecord.backend.impl.oracle.config import OracleConnectionConfig
from rhosocial.activerecord.backend.impl.oracle.expression.query_parts.partition import (
    OraclePartitionValue,
)
from rhosocial.activerecord.backend.suggestion import (
    CreateTableRequest,
    DropTableRequest,
    PartitionProperty,
    PartitionRequest,
    PartitionStrategy,
    SuggestionAnswerStatus,
    SuggestionValueState,
)

#: The scratch tables this walkthrough owns; both are dropped at the end.
SCRATCH_TABLE = "ar_partition_regression"
STAGING_TABLE = "ar_partition_regression_stage"
PARTITION_COLUMN = "created_at"

STRATEGY = PartitionStrategy.RANGE

#: operation -> (suggestion protocol method, capability probe).
OPERATIONS: Tuple[Tuple[str, str, Optional[str]], ...] = (
    ("build", "suggest_partition_build", None),
    ("add", "suggest_partition_add", "supports_add_partition"),
    ("attach", "suggest_partition_attach", "supports_attach_partition"),
    ("detach", "suggest_partition_detach", "supports_detach_partition"),
    ("exchange", "suggest_partition_exchange", "supports_exchange_partition"),
    ("truncate", "suggest_partition_truncate", "supports_truncate_partition"),
    ("split", "suggest_partition_split", "supports_split_partition"),
    ("merge", "suggest_partition_merge", "supports_merge_partition"),
    ("coalesce", "suggest_partition_coalesce", "supports_coalesce_partition"),
    ("move", "suggest_partition_move", "supports_move_partition"),
    ("analyze", "suggest_partition_analyze", "supports_analyze_partition"),
    ("check", "suggest_partition_check", "supports_check_partition"),
    ("optimize", "suggest_partition_optimize", "supports_optimize_partition"),
    ("rebuild", "suggest_partition_rebuild", "supports_rebuild_partition"),
    ("repair", "suggest_partition_repair", "supports_repair_partition"),
    ("retention", "suggest_partition_retention", None),
    ("drop", "suggest_partition_drop", "supports_drop_partition"),
    ("remove_partitioning", "suggest_partition_remove_partitioning", "supports_remove_partitioning"),
    ("table_drop", "suggest_partition_table_drop", None),
)

#: Scratch DDL, kept as readable SQL because it is the fixture, not the subject.
SETUP_SQL: Tuple[str, ...] = (
    f"CREATE TABLE {SCRATCH_TABLE} ("
    f" id NUMBER NOT NULL,"
    f" {PARTITION_COLUMN} DATE NOT NULL,"
    f" payload VARCHAR2(255),"
    f" CONSTRAINT {SCRATCH_TABLE}_pk PRIMARY KEY (id, {PARTITION_COLUMN})"
    f") PARTITION BY RANGE ({PARTITION_COLUMN}) ("
    f" PARTITION p2026_01 VALUES LESS THAN (DATE '2026-02-01'),"
    f" PARTITION p2026_02 VALUES LESS THAN (DATE '2026-03-01'))",
    f"CREATE TABLE {STAGING_TABLE} ("
    f" id NUMBER NOT NULL, {PARTITION_COLUMN} DATE NOT NULL, payload VARCHAR2(255))",
)


@dataclass
class Step:
    """One operation asked against the live scratch table."""

    operation: str
    method: str
    probe: Optional[str]
    request: Any
    executable: bool = True


@dataclass
class Summary:
    """What the walkthrough observed, one count per decision state."""

    valued: int = 0
    refused: int = 0
    absent: int = 0
    unimplemented: int = 0
    executed: int = 0
    skipped: int = 0
    failures: List[str] = field(default_factory=list)


def _definition(dialect, name: str, upper: Any) -> PartitionDefinitionExpression:
    """One RANGE partition bounded by an inline literal."""
    return PartitionDefinitionExpression(
        dialect, name=name, less_than=(OraclePartitionValue(dialect, upper),)
    )


def _live_names(backend) -> List[str]:
    """The scratch table's partition names, read through the public catalogue."""
    backend.introspector.clear_cache()
    state = backend.introspector.get_partition_state(SCRATCH_TABLE)
    return [bound.name for bound in state.bounds]


def _steps(dialect, table: Table, names: Sequence[str]) -> List[Step]:
    """Ask every maintenance intent once, using the live partition names."""
    first = names[0] if names else "P2026_01"
    last = names[-1] if names else "P2026_02"

    requests = {
        "build": PartitionRequest.for_build(
            STRATEGY,
            keys=(Column(dialect, PARTITION_COLUMN),),
            definitions=(
                _definition(dialect, "p2026_01", date(2026, 2, 1)),
                _definition(dialect, "p2026_02", date(2026, 3, 1)),
            ),
            requested=(
                PartitionProperty.STRATEGY,
                PartitionProperty.KEYS,
                PartitionProperty.DEFINITIONS,
            ),
        ),
        "add": PartitionRequest.for_add(
            STRATEGY,
            table=table,
            definitions=(_definition(dialect, "p2026_03", date(2026, 4, 1)),),
        ),
        "attach": PartitionRequest.for_attach(STRATEGY, table=table, names=(last,), target=table),
        "detach": PartitionRequest.for_detach(STRATEGY, table=table, names=(last,), target=table),
        "exchange": PartitionRequest.for_exchange(
            STRATEGY,
            table=table,
            names=(first,),
            target=(Table(dialect, STAGING_TABLE),),
            validation=True,
        ),
        "truncate": PartitionRequest.for_truncate(STRATEGY, table=table, names=(first,)),
        "split": PartitionRequest.for_split(
            STRATEGY,
            table=table,
            source=last,
            target=(
                _definition(dialect, "p2026_02a", date(2026, 2, 15)),
                _definition(dialect, "p2026_02b", date(2026, 3, 1)),
            ),
        ),
        "merge": PartitionRequest.for_merge(
            STRATEGY,
            table=table,
            names=("P2026_02A", "P2026_02B"),
            target=(_definition(dialect, "p2026_m", date(2026, 3, 1)),),
        ),
        "coalesce": PartitionRequest.for_coalesce(STRATEGY, table=table, count=1),
        "move": PartitionRequest.for_move(
            STRATEGY, table=table, names=(first,), destination="USERS"
        ),
        "analyze": PartitionRequest.for_analyze(STRATEGY, table=table, names=(first,)),
        "check": PartitionRequest.for_check(STRATEGY, table=table, names=(first,)),
        "optimize": PartitionRequest.for_optimize(STRATEGY, table=table, names=(first,)),
        "rebuild": PartitionRequest.for_rebuild(STRATEGY, table=table, names=(first,)),
        "repair": PartitionRequest.for_repair(STRATEGY, table=table, names=(first,)),
        "retention": PartitionRequest.for_retention(
            STRATEGY,
            table=table,
            cutoff=date(2026, 2, 15),
            definitions=(
                _definition(dialect, "p2026_01", date(2026, 2, 1)),
                _definition(dialect, "p2026_02", date(2026, 3, 1)),
            ),
        ),
        "drop": PartitionRequest.for_drop(STRATEGY, table=table, names=("P2026_03",)),
        "remove_partitioning": PartitionRequest.for_remove_partitioning(STRATEGY, table=table),
        "table_drop": PartitionRequest.for_table_drop(STRATEGY, table=table),
    }
    return [
        Step(
            operation=operation,
            method=method,
            probe=probe,
            request=requests[operation],
            # A move target tablespace is deployment-specific, so its chain is
            # shown but not executed by the generic walkthrough.
            executable=operation not in ("build", "move"),
        )
        for operation, method, probe in OPERATIONS
    ]


def _print_answer(step: Step, answer: Any) -> str:
    """Print one decision and return the state word for the summary."""
    state = answer.state.value
    print(f"\n[{step.operation}] {step.method} -> {answer.status.value} / {state}")
    if answer.operations:
        for operation in answer.operations:
            sql, params = operation.to_sql()
            print(f"    SQL: {sql}")
            if params:
                print(f"    params: {tuple(params)}")
    if answer.alternatives:
        print("    alternatives: " + ", ".join(item.value for item in answer.alternatives))
    for report in answer.property_reports:
        mark = "honoured" if report.honoured else "refused"
        reason = f" -- {report.reason}" if report.reason else ""
        print(f"    property {report.name.value}: {mark}{reason}")
    return state


def _apply(backend, step: Step, answer: Any, summary: Summary) -> None:
    """Execute a valued chain on the scratch table and read the catalogue back."""
    for operation in answer.operations:
        backend.execute(*operation.to_sql())
    summary.executed += 1
    if step.operation == "table_drop":
        print("    applied: scratch table dropped")
        return
    names = _live_names(backend)
    print(f"    applied; catalogue now: {names or '<no partitions>'}")


def _run(backend, dialect, steps: Iterable[Step], apply: bool) -> Summary:
    summary = Summary()
    for step in steps:
        method = getattr(dialect, step.method, None)
        if method is None:
            summary.unimplemented += 1
            print(f"\n[{step.operation}] {step.method} -> structurally absent")
            continue
        capable = True
        if step.probe is not None:
            probe = getattr(dialect, step.probe, None)
            capable = bool(probe()) if probe is not None else False
            print(f"\n[{step.operation}] probe {step.probe} -> {capable}")
        answer = method(step.request)
        state = _print_answer(step, answer)
        if state == SuggestionValueState.VALUED.value:
            summary.valued += 1
        elif answer.status is SuggestionAnswerStatus.REFUSED:
            summary.refused += 1
        else:
            summary.absent += 1
        if not apply or not step.executable or not capable:
            summary.skipped += 1
            continue
        if state != SuggestionValueState.VALUED.value:
            summary.skipped += 1
            continue
        try:
            _apply(backend, step, answer, summary)
        except Exception as error:  # noqa: BLE001 -- the walkthrough reports, not hides
            summary.failures.append(f"{step.operation}: {error}")
            print(f"    FAILED: {error}")
    return summary


def _run_table_lifecycle(backend, dialect, apply: bool) -> None:
    """Show the CREATE TABLE / DROP TABLE suggestion pair on the staging table."""
    print("\n[table lifecycle]")
    created = dialect.suggest_create_table(
        CreateTableRequest(
            table=Table(dialect, STAGING_TABLE), requested=(PartitionProperty.TABLE,)
        )
    )
    print(
        f"  suggest_create_table -> {created.status.value} / {created.state.value}"
        f" (inline={created.inline}, transactional_ddl={created.transactional_ddl})"
    )
    dropped = dialect.suggest_drop_table(
        DropTableRequest(
            table=Table(dialect, STAGING_TABLE), requested=(PartitionProperty.TABLE,)
        )
    )
    statement = dropped.statements[0].to_sql()[0] if dropped.statements else "<none>"
    print(f"  suggest_drop_table -> {dropped.status.value} / {dropped.state.value}: {statement}")
    if apply and dropped.state is SuggestionValueState.VALUED:
        backend.execute(*dropped.statements[0].to_sql())
        print("  applied: staging table dropped")


def _config_from_environment() -> OracleConnectionConfig:
    return OracleConnectionConfig(
        host=os.getenv("ORACLE_HOST", "127.0.0.1"),
        port=int(os.getenv("ORACLE_PORT", "1521")),
        database=os.getenv("ORACLE_DATABASE", "FREEPDB1"),
        username=os.getenv("ORACLE_USER", "system"),
        password=os.getenv("ORACLE_PASSWORD", ""),
    )


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--apply",
        action="store_true",
        help="create the scratch tables and execute every valued, supported chain",
    )
    args = parser.parse_args(argv)

    config = _config_from_environment()
    backend = OracleBackend(connection_config=config)
    try:
        backend.connect()
    except Exception as error:  # noqa: BLE001 -- a live database is required
        print(f"cannot connect to Oracle at {config.host}:{config.port}: {error}", file=sys.stderr)
        print(
            "set ORACLE_HOST / ORACLE_PORT / ORACLE_DATABASE / ORACLE_USER / ORACLE_PASSWORD",
            file=sys.stderr,
        )
        return 2

    backend.introspect_and_adapt()
    dialect = backend.dialect
    print(f"connected: {config.host}:{config.port} database={config.database}")
    print(f"dialect: {dialect.name} version={getattr(dialect, 'version', None)}")
    print(f"mode: {'apply' if args.apply else 'dry run'}")
    print(f"table partitioning: {dialect.supports_table_partitioning()}")

    try:
        if args.apply:
            for statement in SETUP_SQL:
                backend.execute(statement)
            backend.introspector.clear_cache()
        else:
            print(
                "dry run: the scratch table is not created; suggestions are asked "
                "with the planned partition layout"
            )
        names = _live_names(backend) if args.apply else ["P2026_01", "P2026_02"]
        print(f"live partitions: {names or '<none>'}")
        table = Table(dialect, SCRATCH_TABLE)
        summary = _run(backend, dialect, _steps(dialect, table, names), args.apply)
        _run_table_lifecycle(backend, dialect, args.apply)
    finally:
        if args.apply:
            for name in (SCRATCH_TABLE, STAGING_TABLE):
                backend.execute(
                    *DropTableStatement(dialect, Table(dialect, name), if_exists=True).to_sql()
                )
        backend.disconnect()

    print("\nsummary")
    print(f"  valued={summary.valued} refused={summary.refused} absent={summary.absent}")
    print(
        f"  executed={summary.executed} skipped={summary.skipped} "
        f"unimplemented={summary.unimplemented}"
    )
    for failure in summary.failures:
        print(f"  failure: {failure}")
    return 1 if summary.failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
