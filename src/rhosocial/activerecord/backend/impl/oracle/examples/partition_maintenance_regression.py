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

The table-lifecycle section prints the full CREATE/DROP TABLE plans: every step
role and its SQL, the failure policy and advisories, sequence dispositions, the
generated-key prelude, foreign keys last, and the partition clause. Oracle
declares partitions inline in CREATE TABLE, so the plan has no child-table
steps. Oracle DDL is not transactional: a multi-step chain still runs, but it is
STOP_AND_REPORT with the non-transactional advisories.
"""

from __future__ import annotations

import argparse
import os
import sys
from dataclasses import dataclass, field
from datetime import date
from typing import Any, Callable, Iterable, List, Optional, Sequence, Tuple

from rhosocial.activerecord.backend.expression import Column
from rhosocial.activerecord.backend.expression.objects import Table
from rhosocial.activerecord.backend.expression.statements import (
    DropTableStatement,
    IndexDefinition,
    PartitionDefinitionExpression,
    TableConstraint,
    TableForeignKeyConstraint,
)
from rhosocial.activerecord.backend.expression.types import IntegerType
from rhosocial.activerecord.backend.suggestion import (
    CommentShape,
    ConstraintKind,
    ConstraintShape,
    CreateTableRequest,
    CreateTableSuggestion,
    DropTableRequest,
    GeneratedKeyPreference,
    GeneratedKeyRequest,
    IndexShape,
    PartitionAddRequest,
    PartitionAnalyzeRequest,
    PartitionAttachRequest,
    PartitionBuildRequest,
    PartitionCheckRequest,
    PartitionCoalesceRequest,
    PartitionDetachRequest,
    PartitionDropRequest,
    PartitionExchangeRequest,
    PartitionMergeRequest,
    PartitionMoveRequest,
    PartitionOptimizeRequest,
    PartitionProperty,
    PartitionRebuildRequest,
    PartitionRemovePartitioningRequest,
    PartitionRepairRequest,
    PartitionRetentionRequest,
    PartitionSplitRequest,
    PartitionStrategy,
    PartitionTableDropRequest,
    PartitionTruncateRequest,
    SuggestionAnswerStatus,
    SuggestionValueState,
    TableStepRole,
)

from rhosocial.activerecord.backend.impl.oracle.backend import OracleBackend
from rhosocial.activerecord.backend.impl.oracle.config import OracleConnectionConfig
from rhosocial.activerecord.backend.impl.oracle.dialect import OracleDialect
from rhosocial.activerecord.backend.impl.oracle.expression.query_parts.partition import (
    OraclePartitionValue,
)

#: The scratch tables this walkthrough owns; both are dropped at the end.
SCRATCH_TABLE = "ar_partition_regression"
STAGING_TABLE = "ar_partition_regression_stage"
#: The table the CREATE TABLE plan is formatted for; it is never created.
LIFECYCLE_TABLE = "ar_partition_lifecycle"
PARTITION_COLUMN = "created_at"

STRATEGY = PartitionStrategy.RANGE

#: operation -> (suggestion method, capability probe), both read off the
#: dialect class so the walkthrough calls declared methods, never a spelling.
OPERATIONS: Tuple[Tuple[str, Callable[..., Any], Optional[Callable[..., bool]]], ...] = (
    ("build", OracleDialect.suggest_partition_build, None),
    ("add", OracleDialect.suggest_partition_add, OracleDialect.supports_add_partition),
    ("attach", OracleDialect.suggest_partition_attach, OracleDialect.supports_attach_partition),
    ("detach", OracleDialect.suggest_partition_detach, OracleDialect.supports_detach_partition),
    (
        "exchange",
        OracleDialect.suggest_partition_exchange,
        OracleDialect.supports_exchange_partition,
    ),
    (
        "truncate",
        OracleDialect.suggest_partition_truncate,
        OracleDialect.supports_truncate_partition,
    ),
    ("split", OracleDialect.suggest_partition_split, OracleDialect.supports_split_partition),
    ("merge", OracleDialect.suggest_partition_merge, OracleDialect.supports_merge_partition),
    (
        "coalesce",
        OracleDialect.suggest_partition_coalesce,
        OracleDialect.supports_coalesce_partition,
    ),
    ("move", OracleDialect.suggest_partition_move, OracleDialect.supports_move_partition),
    ("analyze", OracleDialect.suggest_partition_analyze, OracleDialect.supports_analyze_partition),
    ("check", OracleDialect.suggest_partition_check, OracleDialect.supports_check_partition),
    (
        "optimize",
        OracleDialect.suggest_partition_optimize,
        OracleDialect.supports_optimize_partition,
    ),
    ("rebuild", OracleDialect.suggest_partition_rebuild, OracleDialect.supports_rebuild_partition),
    ("repair", OracleDialect.suggest_partition_repair, OracleDialect.supports_repair_partition),
    ("retention", OracleDialect.suggest_partition_retention, None),
    ("drop", OracleDialect.suggest_partition_drop, OracleDialect.supports_drop_partition),
    (
        "remove_partitioning",
        OracleDialect.suggest_partition_remove_partitioning,
        OracleDialect.supports_remove_partitioning,
    ),
    ("table_drop", OracleDialect.suggest_partition_table_drop, None),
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
    method: Callable[..., Any]
    probe: Optional[Callable[..., bool]]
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
        "build": PartitionBuildRequest(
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
        "add": PartitionAddRequest(
            STRATEGY,
            table=table,
            definitions=(_definition(dialect, "p2026_03", date(2026, 4, 1)),),
        ),
        "attach": PartitionAttachRequest(STRATEGY, table=table, names=(last,), target=(table,)),
        "detach": PartitionDetachRequest(STRATEGY, table=table, names=(last,), target=(table,)),
        "exchange": PartitionExchangeRequest(
            STRATEGY,
            table=table,
            names=(first,),
            target=(Table(dialect, STAGING_TABLE),),
            validation=True,
        ),
        "truncate": PartitionTruncateRequest(STRATEGY, table=table, names=(first,)),
        "split": PartitionSplitRequest(
            STRATEGY,
            table=table,
            source=last,
            target=(
                _definition(dialect, "p2026_02a", date(2026, 2, 15)),
                _definition(dialect, "p2026_02b", date(2026, 3, 1)),
            ),
        ),
        "merge": PartitionMergeRequest(
            STRATEGY,
            table=table,
            names=("P2026_02A", "P2026_02B"),
            target=(_definition(dialect, "p2026_m", date(2026, 3, 1)),),
        ),
        "coalesce": PartitionCoalesceRequest(STRATEGY, table=table, count=1),
        "move": PartitionMoveRequest(STRATEGY, table=table, names=(first,), destination="USERS"),
        "analyze": PartitionAnalyzeRequest(STRATEGY, table=table, names=(first,)),
        "check": PartitionCheckRequest(STRATEGY, table=table, names=(first,)),
        "optimize": PartitionOptimizeRequest(STRATEGY, table=table, names=(first,)),
        "rebuild": PartitionRebuildRequest(STRATEGY, table=table, names=(first,)),
        "repair": PartitionRepairRequest(STRATEGY, table=table, names=(first,)),
        "retention": PartitionRetentionRequest(
            STRATEGY,
            table=table,
            cutoff=date(2026, 2, 15),
            definitions=(
                _definition(dialect, "p2026_01", date(2026, 2, 1)),
                _definition(dialect, "p2026_02", date(2026, 3, 1)),
            ),
        ),
        "drop": PartitionDropRequest(STRATEGY, table=table, names=("P2026_03",)),
        "remove_partitioning": PartitionRemovePartitioningRequest(STRATEGY, table=table),
        "table_drop": PartitionTableDropRequest(STRATEGY, table=table),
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
        method = step.method
        if method is None:
            summary.unimplemented += 1
            print(f"\n[{step.operation}] <absent> -> structurally absent")
            continue
        capable = True
        if step.probe is not None:
            probe = step.probe
            capable = bool(probe(dialect))
            print(f"\n[{step.operation}] probe {probe.__name__} -> {capable}")
        answer = method(dialect, step.request)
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


def _step_sql(step) -> str:
    """One step's SQL, or the reason it has none."""
    if step.statement is None:
        return "<no statement: the derivation layer materialises it>"
    sql, params = step.statement.to_sql()
    return f"{sql} {tuple(params)}" if params else sql


def _print_table_answer(label: str, answer: Any, *, sequences: bool = False) -> None:
    """Print one CREATE/DROP TABLE plan field by field."""
    print(f"\n  {label} -> {answer.status.value} / {answer.state.value}")
    print(f"    inline={answer.inline} transactional_ddl={answer.transactional_ddl}")
    generated = answer.generated_key if isinstance(answer, CreateTableSuggestion) else None
    if generated is not None:
        sequence = generated.sequence
        print(
            f"    generated key: mechanism={generated.mechanism.value}"
            f" origin={generated.origin.value} action={generated.action.value}"
        )
        if sequence is not None:
            print(
                f"      sequence prelude: create={sequence.create}"
                f" name={sequence.name or '<caller-named>'} owned_by={sequence.owned_by}"
            )
        if generated.alternatives:
            print("      alternatives: " + ", ".join(item.value for item in generated.alternatives))
        if generated.reason:
            print(f"      reason: {generated.reason}")
    partition = answer.partition if isinstance(answer, CreateTableSuggestion) else None
    if partition is not None:
        children = [step for step in answer.steps if step.role is TableStepRole.PARTITION_CHILD]
        print(
            f"    partition: {partition.status.value} / {partition.state.value}"
            f" child_table_steps={len(children)}"
        )
        if not children:
            print("      children: none -- Oracle declares partitions inline in CREATE TABLE")
        for operation in partition.operations or ():
            print(f"      clause: {operation.to_sql()[0]}")
    print(f"    steps ({len(answer.steps)}):")
    for position, step in enumerate(answer.steps, 1):
        target = f" target={step.target}" if step.target else ""
        print(f"      {position}. {step.role.value}{target}")
        print(f"         SQL: {_step_sql(step)}")
    if answer.steps:
        print("    order: " + " -> ".join(step.role.value for step in answer.steps))
        constraints = [
            position
            for position, step in enumerate(answer.steps, 1)
            if step.role is TableStepRole.CONSTRAINT
        ]
        if constraints:
            print(f"    constraint steps: {constraints}" " (foreign keys are deferred to the end)")
    print(f"    failure policy: {answer.failure_policy.value}")
    print("    advisories: " + (", ".join(item.value for item in answer.advisories) or "<none>"))
    if sequences:
        dispositions = answer.sequence_dispositions
        print(
            "    sequence dispositions: "
            + (", ".join(f"{name}={state.value}" for name, state in dispositions) or "<none>")
        )
        print(
            f"      owned={answer.owned_sequences or ()}"
            f" external={answer.external_sequences or ()}"
        )
    if answer.alternatives:
        print("    alternatives: " + ", ".join(str(item) for item in answer.alternatives))
    if answer.reason:
        print(f"    reason: {answer.reason}")


def _run_table_lifecycle(backend, dialect, apply: bool) -> None:
    """Show the CREATE TABLE / DROP TABLE suggestion pair, plan and all."""
    print("\n[table lifecycle]")
    index = IndexDefinition(
        dialect, name=f"ix_{LIFECYCLE_TABLE}_payload", columns=["payload"], unique=True
    )
    foreign_key = TableConstraint(
        dialect,
        branch=TableForeignKeyConstraint(
            dialect,
            columns=["parent_id"],
            references=(Table(dialect, SCRATCH_TABLE), ["id", PARTITION_COLUMN]),
        ),
        name=f"fk_{LIFECYCLE_TABLE}_parent",
    )
    created = dialect.suggest_create_table(
        CreateTableRequest(
            table=Table(dialect, LIFECYCLE_TABLE),
            requested=(PartitionProperty.TABLE,),
            indexes=(
                IndexShape(
                    name=f"ix_{LIFECYCLE_TABLE}_payload",
                    columns=("payload",),
                    unique=True,
                    declaration=index,
                ),
            ),
            constraints=(
                ConstraintShape(
                    kind=ConstraintKind.FOREIGN_KEY,
                    name=f"fk_{LIFECYCLE_TABLE}_parent",
                    declaration=foreign_key,
                ),
            ),
            comments=CommentShape(
                table=True,
                columns=("payload",),
                table_text="lifecycle walkthrough",
                column_texts=("payload walkthrough",),
            ),
            partition=PartitionBuildRequest(
                PartitionStrategy.RANGE,
                keys=(Column(dialect, PARTITION_COLUMN),),
                definitions=(
                    _definition(dialect, "p2026_01", date(2026, 2, 1)),
                    _definition(dialect, "p2026_02", date(2026, 3, 1)),
                ),
            ),
            generated_key=GeneratedKeyRequest(
                default_type=IntegerType(),
                preference=GeneratedKeyPreference.SEQUENCE,
            ),
        )
    )
    _print_table_answer("suggest_create_table", created)

    # A preference Oracle cannot express is refused with alternatives and a
    # reason, never silently replaced.
    refused_key = dialect.suggest_create_table(
        CreateTableRequest(
            table=Table(dialect, LIFECYCLE_TABLE),
            generated_key=GeneratedKeyRequest(
                default_type=IntegerType(),
                preference=GeneratedKeyPreference.AUTO_INCREMENT,
            ),
        )
    )
    _print_table_answer("suggest_create_table (AUTO_INCREMENT)", refused_key)

    dropped = dialect.suggest_drop_table(
        DropTableRequest(
            table=Table(dialect, STAGING_TABLE),
            requested=(PartitionProperty.TABLE,),
            inbound_foreign_keys=(f"{LIFECYCLE_TABLE}_child.fk_parent",),
            owned_sequences=(f"{STAGING_TABLE}_id_seq",),
            external_sequences=(f"{STAGING_TABLE}_audit_seq",),
            if_exists=True,
        )
    )
    _print_table_answer("suggest_drop_table (dependent facts)", dropped, sequences=True)

    # The plans above are printed, not executed: a TABLE step has no statement
    # (the derivation layer creates it), and the dependent objects are
    # illustrative. This plain request is the executable one.
    plain = dialect.suggest_drop_table(
        DropTableRequest(table=Table(dialect, STAGING_TABLE), requested=(PartitionProperty.TABLE,))
    )
    statement = plain.statements[0].to_sql()[0] if plain.statements else "<none>"
    print(
        f"\n  plain suggest_drop_table -> {plain.status.value} / {plain.state.value}:"
        f" {statement}"
    )
    if apply and plain.state is SuggestionValueState.VALUED:
        backend.execute(*plain.statements[0].to_sql())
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
    print(f"dialect: {dialect.name} version={dialect.version_or_none}")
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
