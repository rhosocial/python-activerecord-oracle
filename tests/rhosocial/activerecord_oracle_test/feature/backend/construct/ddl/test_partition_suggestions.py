# tests/rhosocial/activerecord_oracle_test/feature/backend/construct/ddl/test_partition_suggestions.py
"""Oracle's per-operation partition suggestion contracts.

The implemented surface is read from the dialect's protocols, never from a
test-side support list. Each answered operation must keep the canonical value
invariants; valued answers are rendered through Oracle's own expression nodes.
"""

import dataclasses
from datetime import date

import pytest

from rhosocial.activerecord.backend.expression import Column
from rhosocial.activerecord.backend.expression.objects import Table
from rhosocial.activerecord.backend.expression.statements import (
    PartitionDefinitionExpression,
)
from rhosocial.activerecord.backend.impl.oracle.dialect import OracleDialect
from rhosocial.activerecord.backend.impl.oracle.expression.query_parts.partition import (
    OraclePartitionValue,
)
from rhosocial.activerecord.backend.suggestion import (
    CreateTableRequest,
    CreateTableSuggestion,
    DropTableRequest,
    DropTableSuggestion,
    PartitionOperation,
    PartitionRequest,
    PartitionStrategy,
    SuggestionAnswerStatus,
    SuggestionValueState,
)
from rhosocial.activerecord.backend.suggestion import definitions as suggestion_values
from rhosocial.activerecord.backend.suggestion import protocols as suggestion_protocols
from rhosocial.activerecord.migration.manager import TableMigrationManager


@pytest.fixture
def dialect():
    return OracleDialect(version=(19, 0, 0))


def _suffix(operation):
    return "".join(part.capitalize() for part in operation.value.split("_"))


def _protocol(operation):
    return getattr(suggestion_protocols, f"Partition{_suffix(operation)}SuggestionSupport")


def _range(dialect, name, bound):
    return PartitionDefinitionExpression(
        dialect, name=name, less_than=(OraclePartitionValue(dialect, bound),)
    )


def _fields(dialect, operation):
    table = Table(dialect, "orders")
    definitions = (_range(dialect, "p0", 100), _range(dialect, "p1", 200))
    return {
        PartitionOperation.BUILD: {
            "keys": (Column(dialect, "id"),),
            "definitions": definitions,
        },
        PartitionOperation.ADD: dict(table=table, definitions=(_range(dialect, "p2", 300),)),
        PartitionOperation.DROP: dict(table=table, names=("p0",)),
        PartitionOperation.TRUNCATE: dict(table=table, names=("p0",)),
        PartitionOperation.DETACH: dict(table=table, names=("p0",), target=table),
        PartitionOperation.ATTACH: dict(table=table, names=("p0",), target=table),
        PartitionOperation.EXCHANGE: dict(
            table=table, names=("p0",), target=table, validation=True
        ),
        PartitionOperation.SPLIT: dict(table=table, source="p0", target=definitions),
        PartitionOperation.MERGE: dict(
            table=table, names=("p0", "p1"), target=(_range(dialect, "p01", 200),)
        ),
        PartitionOperation.COALESCE: dict(table=table, count=1),
        PartitionOperation.REMOVE_PARTITIONING: dict(table=table),
        PartitionOperation.MOVE: dict(table=table, names=("p0",), destination="fast"),
        PartitionOperation.ANALYZE: dict(table=table, names=("p0",)),
        PartitionOperation.CHECK: dict(table=table, names=("p0",)),
        PartitionOperation.OPTIMIZE: dict(table=table, names=("p0",)),
        PartitionOperation.REBUILD: dict(table=table, names=("p0",)),
        PartitionOperation.REPAIR: dict(table=table, names=("p0",)),
        PartitionOperation.RETENTION: dict(
            table=table,
            definitions=(
                _range(dialect, "p0", date(2024, 1, 1)),
                _range(dialect, "p1", date(2024, 2, 1)),
            ),
            cutoff=date(2024, 2, 15),
        ),
        PartitionOperation.TABLE_DROP: dict(table=table),
    }.get(operation, {})


def _request(dialect, operation, **overrides):
    strategy = (
        PartitionStrategy.HASH
        if operation is PartitionOperation.COALESCE
        else PartitionStrategy.RANGE
    )
    strategy = overrides.pop("strategy", strategy)
    fields = _fields(dialect, operation)
    fields.update(overrides)
    return getattr(PartitionRequest, f"for_{operation.value}")(strategy, **fields)


def _assert_invariants(answer):
    assert dataclasses.is_dataclass(answer)
    assert not hasattr(answer, "reason")
    if answer.state is SuggestionValueState.VALUED:
        assert answer.operations and answer.is_actionable
    else:
        assert answer.operations == () and not answer.is_actionable
    if answer.status is SuggestionAnswerStatus.REFUSED:
        assert answer.state is SuggestionValueState.ABSENT
        assert answer.alternatives
        assert all(isinstance(item, PartitionOperation) for item in answer.alternatives)


@pytest.mark.parametrize("operation", list(PartitionOperation), ids=lambda item: item.value)
def test_protocol_presence_and_resolution_agree(dialect, operation):
    method_name = f"suggest_partition_{operation.value}"
    offered = isinstance(dialect, _protocol(operation))
    assert offered == callable(getattr(dialect, method_name, None)), operation
    request = PartitionRequest(
        operation=operation, strategy=PartitionStrategy.RANGE, requested=()
    )
    resolution = TableMigrationManager.partition_suggestion_outcome(dialect, request)
    assert resolution.implemented is offered, operation
    if offered:
        assert type(resolution.answer) is getattr(
            suggestion_values, f"Partition{_suffix(operation)}Suggestion"
        )
        _assert_invariants(resolution.answer)
    else:
        assert resolution.answer is None, operation


def test_only_the_native_subpartition_intents_are_absent(dialect):
    """Oracle has no per-subpartition maintenance entry point."""
    for operation in (
        PartitionOperation.SUB_ADD,
        PartitionOperation.SUB_DROP,
        PartitionOperation.SUB_SPLIT,
        PartitionOperation.SUB_MERGE,
        PartitionOperation.SUB_MOVE,
        PartitionOperation.SUB_EXCHANGE,
        PartitionOperation.SUB_COALESCE,
    ):
        assert not isinstance(dialect, _protocol(operation))
        assert not hasattr(dialect, f"suggest_partition_{operation.value}")


def test_the_nine_unspellable_intents_are_explicit_refusals(dialect):
    for operation in (
        PartitionOperation.DETACH,
        PartitionOperation.ATTACH,
        PartitionOperation.REMOVE_PARTITIONING,
        PartitionOperation.ANALYZE,
        PartitionOperation.CHECK,
        PartitionOperation.OPTIMIZE,
        PartitionOperation.REBUILD,
        PartitionOperation.REPAIR,
    ):
        answer = getattr(dialect, f"suggest_partition_{operation.value}")(_request(dialect, operation))
        assert answer.status is SuggestionAnswerStatus.REFUSED, operation
        _assert_invariants(answer)


@pytest.mark.parametrize(
    "operation,expected",
    [
        (PartitionOperation.ADD, 'ALTER TABLE "ORDERS" ADD PARTITION "P2" VALUES LESS THAN (300)'),
        (PartitionOperation.DROP, 'ALTER TABLE "ORDERS" DROP PARTITION "P0"'),
        (PartitionOperation.TRUNCATE, 'ALTER TABLE "ORDERS" TRUNCATE PARTITION "P0"'),
        (
            PartitionOperation.EXCHANGE,
            'ALTER TABLE "ORDERS" EXCHANGE PARTITION "P0" WITH TABLE "ORDERS" WITH VALIDATION',
        ),
        (
            PartitionOperation.SPLIT,
            'ALTER TABLE "ORDERS" SPLIT PARTITION "P0" AT (100) INTO (PARTITION "P0", PARTITION "P1")',
        ),
        (
            PartitionOperation.MERGE,
            'ALTER TABLE "ORDERS" MERGE PARTITIONS "P0", "P1" INTO PARTITION "P01"',
        ),
        (PartitionOperation.COALESCE, 'ALTER TABLE "ORDERS" COALESCE PARTITION'),
        (PartitionOperation.MOVE, 'ALTER TABLE "ORDERS" MOVE PARTITION "P0" TABLESPACE "FAST"'),
        (PartitionOperation.TABLE_DROP, 'DROP TABLE "ORDERS"'),
    ],
)
def test_happy_paths_render_real_oracle_sql(dialect, operation, expected):
    answer = getattr(dialect, f"suggest_partition_{operation.value}")(_request(dialect, operation))
    assert answer.status is SuggestionAnswerStatus.SATISFIED
    assert answer.state is SuggestionValueState.VALUED
    assert " | ".join(node.to_sql()[0] for node in answer.operations) == expected


def test_build_returns_a_real_partition_by_clause(dialect):
    answer = dialect.suggest_partition_build(_request(dialect, PartitionOperation.BUILD))
    assert answer.state is SuggestionValueState.VALUED
    assert answer.operations[0].to_sql()[0].startswith(" PARTITION BY RANGE (")
    assert '"P0"' in answer.operations[0].to_sql()[0]


def test_retention_drops_partitions_at_or_below_the_cutoff(dialect):
    answer = dialect.suggest_partition_retention(_request(dialect, PartitionOperation.RETENTION))
    assert answer.state is SuggestionValueState.VALUED
    sql = " | ".join(node.to_sql()[0] for node in answer.operations)
    assert '"P0"' in sql and '"P1"' in sql
    assert "DROP PARTITION" in sql


def test_empty_names_are_a_satisfied_no_action(dialect):
    answer = dialect.suggest_partition_drop(
        _request(dialect, PartitionOperation.DROP, names=())
    )
    assert answer.status is SuggestionAnswerStatus.SATISFIED
    assert answer.state is SuggestionValueState.ABSENT
    assert answer.operations == ()


def test_capability_probes_gate_their_operation(dialect, monkeypatch):
    monkeypatch.setattr(dialect, "supports_add_partition", lambda: False)
    answer = dialect.suggest_partition_add(_request(dialect, PartitionOperation.ADD))
    assert answer.status is SuggestionAnswerStatus.REFUSED
    _assert_invariants(answer)


def test_create_and_drop_table_are_a_backend_owned_pair(dialect):
    # Oracle's namespace is owner/schema; it declares no catalog level.
    table = Table(dialect, "orders", schema_name="app")
    create = dialect.suggest_create_table(CreateTableRequest(table=table))
    assert type(create) is CreateTableSuggestion
    assert create.inline is True

    drop = dialect.suggest_drop_table(DropTableRequest(table=table))
    assert type(drop) is DropTableSuggestion
    assert drop.inline is True
    assert drop.statements[0].table is table
    assert drop.statements[0].table.schema_name == "app"

    partition_drop = dialect.suggest_partition_table_drop(
        PartitionRequest.for_table_drop(PartitionStrategy.RANGE, table=table)
    )
    assert [node.to_sql() for node in partition_drop.operations] == [
        statement.to_sql() for statement in drop.statements
    ]


def test_lifecycle_requests_reject_bare_table_names():
    with pytest.raises(TypeError, match="Table reference"):
        CreateTableRequest(table="orders")
    with pytest.raises(TypeError, match="Table reference"):
        DropTableRequest(table="orders")
    with pytest.raises(TypeError, match="Table reference"):
        PartitionRequest.for_table_drop(PartitionStrategy.RANGE, table="orders")
