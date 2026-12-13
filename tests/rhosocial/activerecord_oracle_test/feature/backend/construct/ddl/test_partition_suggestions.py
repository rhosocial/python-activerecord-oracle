# tests/rhosocial/activerecord_oracle_test/feature/backend/construct/ddl/test_partition_suggestions.py
"""Oracle's per-operation partition suggestion contracts.

One operation, one protocol, one method, one value class. The implemented
surface is read from the dialect's protocols, never from a test-side support
list; each answered operation must keep the canonical value invariants and
valued answers are rendered through Oracle's own expression nodes.
"""

import dataclasses
from datetime import date

import pytest
from rhosocial.activerecord.backend.expression import Column
from rhosocial.activerecord.backend.expression.objects import Table
from rhosocial.activerecord.backend.expression.statements import (
    PartitionDefinitionExpression,
)
from rhosocial.activerecord.backend.suggestion import (
    CreateTableRequest,
    CreateTableSuggestion,
    DropTableRequest,
    DropTableSuggestion,
    PartitionAddRequest,
    PartitionAddSuggestion,
    PartitionAnalyzeRequest,
    PartitionAnalyzeSuggestion,
    PartitionAttachRequest,
    PartitionAttachSuggestion,
    PartitionBuildRequest,
    PartitionBuildSuggestion,
    PartitionCheckRequest,
    PartitionCheckSuggestion,
    PartitionCoalesceRequest,
    PartitionCoalesceSuggestion,
    PartitionDetachRequest,
    PartitionDetachSuggestion,
    PartitionDropRequest,
    PartitionDropSuggestion,
    PartitionExchangeRequest,
    PartitionExchangeSuggestion,
    PartitionMergeRequest,
    PartitionMergeSuggestion,
    PartitionMoveRequest,
    PartitionMoveSuggestion,
    PartitionOperation,
    PartitionOptimizeRequest,
    PartitionOptimizeSuggestion,
    PartitionRebuildRequest,
    PartitionRebuildSuggestion,
    PartitionRemovePartitioningRequest,
    PartitionRemovePartitioningSuggestion,
    PartitionRepairRequest,
    PartitionRepairSuggestion,
    PartitionRetentionRequest,
    PartitionRetentionSuggestion,
    PartitionSplitRequest,
    PartitionSplitSuggestion,
    PartitionStrategy,
    PartitionSubAddRequest,
    PartitionSubAddSuggestion,
    PartitionSubCoalesceRequest,
    PartitionSubCoalesceSuggestion,
    PartitionSubDropRequest,
    PartitionSubDropSuggestion,
    PartitionSubExchangeRequest,
    PartitionSubExchangeSuggestion,
    PartitionSubMergeRequest,
    PartitionSubMergeSuggestion,
    PartitionSubMoveRequest,
    PartitionSubMoveSuggestion,
    PartitionSubSplitRequest,
    PartitionSubSplitSuggestion,
    PartitionTableDropRequest,
    PartitionTableDropSuggestion,
    PartitionTruncateRequest,
    PartitionTruncateSuggestion,
    SuggestionAnswerStatus,
    SuggestionValueState,
    resolve_partition_suggestion,
)
from rhosocial.activerecord.backend.suggestion.protocols import (
    PartitionAddSuggestionSupport,
    PartitionAnalyzeSuggestionSupport,
    PartitionAttachSuggestionSupport,
    PartitionBuildSuggestionSupport,
    PartitionCheckSuggestionSupport,
    PartitionCoalesceSuggestionSupport,
    PartitionDetachSuggestionSupport,
    PartitionDropSuggestionSupport,
    PartitionExchangeSuggestionSupport,
    PartitionMergeSuggestionSupport,
    PartitionMoveSuggestionSupport,
    PartitionOptimizeSuggestionSupport,
    PartitionRebuildSuggestionSupport,
    PartitionRemovePartitioningSuggestionSupport,
    PartitionRepairSuggestionSupport,
    PartitionRetentionSuggestionSupport,
    PartitionSplitSuggestionSupport,
    PartitionSubAddSuggestionSupport,
    PartitionSubCoalesceSuggestionSupport,
    PartitionSubDropSuggestionSupport,
    PartitionSubExchangeSuggestionSupport,
    PartitionSubMergeSuggestionSupport,
    PartitionSubMoveSuggestionSupport,
    PartitionSubSplitSuggestionSupport,
    PartitionTableDropSuggestionSupport,
    PartitionTruncateSuggestionSupport,
)

from rhosocial.activerecord.backend.impl.oracle.dialect import OracleDialect
from rhosocial.activerecord.backend.impl.oracle.expression.query_parts.partition import (
    OraclePartitionValue,
)


@pytest.fixture
def dialect():
    return OracleDialect(version=(19, 0, 0))


#: (protocol, request class, value class) for every operation, one row each.
_CASES = {
    PartitionOperation.BUILD: (
        PartitionBuildSuggestionSupport,
        PartitionBuildRequest,
        PartitionBuildSuggestion,
    ),
    PartitionOperation.ADD: (
        PartitionAddSuggestionSupport,
        PartitionAddRequest,
        PartitionAddSuggestion,
    ),
    PartitionOperation.DROP: (
        PartitionDropSuggestionSupport,
        PartitionDropRequest,
        PartitionDropSuggestion,
    ),
    PartitionOperation.TRUNCATE: (
        PartitionTruncateSuggestionSupport,
        PartitionTruncateRequest,
        PartitionTruncateSuggestion,
    ),
    PartitionOperation.DETACH: (
        PartitionDetachSuggestionSupport,
        PartitionDetachRequest,
        PartitionDetachSuggestion,
    ),
    PartitionOperation.ATTACH: (
        PartitionAttachSuggestionSupport,
        PartitionAttachRequest,
        PartitionAttachSuggestion,
    ),
    PartitionOperation.EXCHANGE: (
        PartitionExchangeSuggestionSupport,
        PartitionExchangeRequest,
        PartitionExchangeSuggestion,
    ),
    PartitionOperation.SPLIT: (
        PartitionSplitSuggestionSupport,
        PartitionSplitRequest,
        PartitionSplitSuggestion,
    ),
    PartitionOperation.MERGE: (
        PartitionMergeSuggestionSupport,
        PartitionMergeRequest,
        PartitionMergeSuggestion,
    ),
    PartitionOperation.COALESCE: (
        PartitionCoalesceSuggestionSupport,
        PartitionCoalesceRequest,
        PartitionCoalesceSuggestion,
    ),
    PartitionOperation.REMOVE_PARTITIONING: (
        PartitionRemovePartitioningSuggestionSupport,
        PartitionRemovePartitioningRequest,
        PartitionRemovePartitioningSuggestion,
    ),
    PartitionOperation.MOVE: (
        PartitionMoveSuggestionSupport,
        PartitionMoveRequest,
        PartitionMoveSuggestion,
    ),
    PartitionOperation.ANALYZE: (
        PartitionAnalyzeSuggestionSupport,
        PartitionAnalyzeRequest,
        PartitionAnalyzeSuggestion,
    ),
    PartitionOperation.CHECK: (
        PartitionCheckSuggestionSupport,
        PartitionCheckRequest,
        PartitionCheckSuggestion,
    ),
    PartitionOperation.OPTIMIZE: (
        PartitionOptimizeSuggestionSupport,
        PartitionOptimizeRequest,
        PartitionOptimizeSuggestion,
    ),
    PartitionOperation.REBUILD: (
        PartitionRebuildSuggestionSupport,
        PartitionRebuildRequest,
        PartitionRebuildSuggestion,
    ),
    PartitionOperation.REPAIR: (
        PartitionRepairSuggestionSupport,
        PartitionRepairRequest,
        PartitionRepairSuggestion,
    ),
    PartitionOperation.RETENTION: (
        PartitionRetentionSuggestionSupport,
        PartitionRetentionRequest,
        PartitionRetentionSuggestion,
    ),
    PartitionOperation.TABLE_DROP: (
        PartitionTableDropSuggestionSupport,
        PartitionTableDropRequest,
        PartitionTableDropSuggestion,
    ),
    PartitionOperation.SUB_ADD: (
        PartitionSubAddSuggestionSupport,
        PartitionSubAddRequest,
        PartitionSubAddSuggestion,
    ),
    PartitionOperation.SUB_DROP: (
        PartitionSubDropSuggestionSupport,
        PartitionSubDropRequest,
        PartitionSubDropSuggestion,
    ),
    PartitionOperation.SUB_SPLIT: (
        PartitionSubSplitSuggestionSupport,
        PartitionSubSplitRequest,
        PartitionSubSplitSuggestion,
    ),
    PartitionOperation.SUB_MERGE: (
        PartitionSubMergeSuggestionSupport,
        PartitionSubMergeRequest,
        PartitionSubMergeSuggestion,
    ),
    PartitionOperation.SUB_MOVE: (
        PartitionSubMoveSuggestionSupport,
        PartitionSubMoveRequest,
        PartitionSubMoveSuggestion,
    ),
    PartitionOperation.SUB_EXCHANGE: (
        PartitionSubExchangeSuggestionSupport,
        PartitionSubExchangeRequest,
        PartitionSubExchangeSuggestion,
    ),
    PartitionOperation.SUB_COALESCE: (
        PartitionSubCoalesceSuggestionSupport,
        PartitionSubCoalesceRequest,
        PartitionSubCoalesceSuggestion,
    ),
}

#: The operations Oracle's dialect composes a suggestion mixin for.
_IMPLEMENTED = frozenset(
    {
        PartitionOperation.BUILD,
        PartitionOperation.ADD,
        PartitionOperation.DROP,
        PartitionOperation.TRUNCATE,
        PartitionOperation.DETACH,
        PartitionOperation.ATTACH,
        PartitionOperation.EXCHANGE,
        PartitionOperation.SPLIT,
        PartitionOperation.MERGE,
        PartitionOperation.COALESCE,
        PartitionOperation.REMOVE_PARTITIONING,
        PartitionOperation.MOVE,
        PartitionOperation.ANALYZE,
        PartitionOperation.CHECK,
        PartitionOperation.OPTIMIZE,
        PartitionOperation.REBUILD,
        PartitionOperation.REPAIR,
        PartitionOperation.RETENTION,
        PartitionOperation.TABLE_DROP,
    }
)


def _range(dialect, name, bound):
    return PartitionDefinitionExpression(
        dialect, name=name, less_than=(OraclePartitionValue(dialect, bound),)
    )


def _fields(dialect, operation):
    table = Table(dialect, "orders")
    definitions = (_range(dialect, "p0", 100), _range(dialect, "p1", 200))
    if operation is PartitionOperation.BUILD:
        return {"keys": (Column(dialect, "id"),), "definitions": definitions}
    if operation is PartitionOperation.ADD:
        return {"table": table, "definitions": (_range(dialect, "p2", 300),)}
    if operation in (PartitionOperation.DROP, PartitionOperation.TRUNCATE):
        return {"table": table, "names": ("p0",)}
    if operation in (PartitionOperation.DETACH, PartitionOperation.ATTACH):
        return {"table": table, "names": ("p0",), "target": (table,)}
    if operation is PartitionOperation.EXCHANGE:
        return {"table": table, "names": ("p0",), "target": (table,), "validation": True}
    if operation is PartitionOperation.SPLIT:
        return {"table": table, "source": "p0", "target": definitions}
    if operation is PartitionOperation.MERGE:
        return {
            "table": table,
            "names": ("p0", "p1"),
            "target": (_range(dialect, "p01", 200),),
        }
    if operation is PartitionOperation.COALESCE:
        return {"table": table, "count": 1}
    if operation is PartitionOperation.REMOVE_PARTITIONING:
        return {"table": table}
    if operation is PartitionOperation.MOVE:
        return {"table": table, "names": ("p0",), "destination": "fast"}
    if operation in (
        PartitionOperation.ANALYZE,
        PartitionOperation.CHECK,
        PartitionOperation.OPTIMIZE,
        PartitionOperation.REBUILD,
        PartitionOperation.REPAIR,
    ):
        return {"table": table, "names": ("p0",)}
    if operation is PartitionOperation.RETENTION:
        return {
            "table": table,
            "definitions": (
                _range(dialect, "p0", date(2024, 1, 1)),
                _range(dialect, "p1", date(2024, 2, 1)),
            ),
            "cutoff": date(2024, 2, 15),
        }
    if operation is PartitionOperation.TABLE_DROP:
        return {"table": table}
    return {}


def _request(dialect, operation, **overrides):
    strategy = (
        PartitionStrategy.HASH
        if operation is PartitionOperation.COALESCE
        else PartitionStrategy.RANGE
    )
    strategy = overrides.pop("strategy", strategy)
    fields = _fields(dialect, operation)
    fields.update(overrides)
    return _CASES[operation][1](strategy, **fields)


def _suggest(dialect, operation, request):
    """Call the operation's method without a name lookup on the dialect."""
    method = _METHODS[operation]
    return method(dialect, request)


_METHODS = {
    PartitionOperation.BUILD: OracleDialect.suggest_partition_build,
    PartitionOperation.ADD: OracleDialect.suggest_partition_add,
    PartitionOperation.DROP: OracleDialect.suggest_partition_drop,
    PartitionOperation.TRUNCATE: OracleDialect.suggest_partition_truncate,
    PartitionOperation.DETACH: OracleDialect.suggest_partition_detach,
    PartitionOperation.ATTACH: OracleDialect.suggest_partition_attach,
    PartitionOperation.EXCHANGE: OracleDialect.suggest_partition_exchange,
    PartitionOperation.SPLIT: OracleDialect.suggest_partition_split,
    PartitionOperation.MERGE: OracleDialect.suggest_partition_merge,
    PartitionOperation.COALESCE: OracleDialect.suggest_partition_coalesce,
    PartitionOperation.REMOVE_PARTITIONING: (OracleDialect.suggest_partition_remove_partitioning),
    PartitionOperation.MOVE: OracleDialect.suggest_partition_move,
    PartitionOperation.ANALYZE: OracleDialect.suggest_partition_analyze,
    PartitionOperation.CHECK: OracleDialect.suggest_partition_check,
    PartitionOperation.OPTIMIZE: OracleDialect.suggest_partition_optimize,
    PartitionOperation.REBUILD: OracleDialect.suggest_partition_rebuild,
    PartitionOperation.REPAIR: OracleDialect.suggest_partition_repair,
    PartitionOperation.RETENTION: OracleDialect.suggest_partition_retention,
    PartitionOperation.TABLE_DROP: OracleDialect.suggest_partition_table_drop,
}


def _assert_invariants(answer):
    assert dataclasses.is_dataclass(answer)
    assert "reason" not in dir(answer)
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
    protocol, _request_class, value_class = _CASES[operation]
    offered = isinstance(dialect, protocol)
    assert offered is (operation in _IMPLEMENTED), operation
    request = _request(dialect, operation)
    resolution = resolve_partition_suggestion(dialect, request)
    assert resolution.implemented is offered, operation
    if offered:
        assert type(resolution.answer) is value_class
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
        assert not isinstance(dialect, _CASES[operation][0])
        assert f"suggest_partition_{operation.value}" not in dir(dialect)


def test_no_partition_maintenance_family_method_exists(dialect):
    """Each operation is answered by its own method, never one family method."""
    assert "suggest_partition_maintenance" not in dir(dialect)


def test_the_unspellable_intents_are_explicit_refusals(dialect):
    unspellable = (
        PartitionOperation.DETACH,
        PartitionOperation.ATTACH,
        PartitionOperation.REMOVE_PARTITIONING,
        PartitionOperation.ANALYZE,
        PartitionOperation.CHECK,
        PartitionOperation.OPTIMIZE,
        PartitionOperation.REBUILD,
        PartitionOperation.REPAIR,
    )
    for operation in unspellable:
        answer = _suggest(dialect, operation, _request(dialect, operation))
        assert answer.status is SuggestionAnswerStatus.REFUSED, operation
        _assert_invariants(answer)


def test_attach_and_detach_point_at_exchange(dialect):
    for operation in (PartitionOperation.ATTACH, PartitionOperation.DETACH):
        answer = _suggest(dialect, operation, _request(dialect, operation))
        assert answer.alternatives == (PartitionOperation.EXCHANGE,), operation


def test_remove_partitioning_points_at_rebuild(dialect):
    answer = _suggest(
        dialect,
        PartitionOperation.REMOVE_PARTITIONING,
        _request(dialect, PartitionOperation.REMOVE_PARTITIONING),
    )
    assert answer.alternatives == (PartitionOperation.REBUILD,)


def test_maintenance_refusals_point_at_real_maintenance_verbs(dialect):
    allowed = {
        PartitionOperation.ANALYZE,
        PartitionOperation.CHECK,
        PartitionOperation.MOVE,
        PartitionOperation.REBUILD,
    }
    for operation in (
        PartitionOperation.ANALYZE,
        PartitionOperation.CHECK,
        PartitionOperation.OPTIMIZE,
        PartitionOperation.REBUILD,
        PartitionOperation.REPAIR,
    ):
        answer = _suggest(dialect, operation, _request(dialect, operation))
        assert set(answer.alternatives) <= allowed, operation


@pytest.mark.parametrize(
    "operation,expected",
    [
        (
            PartitionOperation.ADD,
            'ALTER TABLE "ORDERS" ADD PARTITION "P2" VALUES LESS THAN (300)',
        ),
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
        (
            PartitionOperation.MOVE,
            'ALTER TABLE "ORDERS" MOVE PARTITION "P0" TABLESPACE "FAST"',
        ),
        (PartitionOperation.TABLE_DROP, 'DROP TABLE "ORDERS"'),
    ],
)
def test_happy_paths_render_real_oracle_sql(dialect, operation, expected):
    answer = _suggest(dialect, operation, _request(dialect, operation))
    assert answer.status is SuggestionAnswerStatus.SATISFIED
    assert answer.state is SuggestionValueState.VALUED
    assert " | ".join(node.to_sql()[0] for node in answer.operations) == expected


def test_build_returns_a_real_partition_by_clause(dialect):
    answer = _suggest(
        dialect, PartitionOperation.BUILD, _request(dialect, PartitionOperation.BUILD)
    )
    assert answer.state is SuggestionValueState.VALUED
    assert answer.operations[0].to_sql()[0].startswith(" PARTITION BY RANGE (")
    assert '"P0"' in answer.operations[0].to_sql()[0]


def test_retention_drops_partitions_at_or_below_the_cutoff(dialect):
    answer = _suggest(
        dialect,
        PartitionOperation.RETENTION,
        _request(dialect, PartitionOperation.RETENTION),
    )
    assert answer.state is SuggestionValueState.VALUED
    sql = " | ".join(node.to_sql()[0] for node in answer.operations)
    assert '"P0"' in sql and '"P1"' in sql
    assert "DROP PARTITION" in sql


def test_retention_without_definitions_points_at_drop_by_name(dialect):
    answer = _suggest(
        dialect,
        PartitionOperation.RETENTION,
        _request(dialect, PartitionOperation.RETENTION, definitions=()),
    )
    assert answer.status is SuggestionAnswerStatus.REFUSED
    assert answer.alternatives == (PartitionOperation.DROP,)


def test_empty_names_are_a_satisfied_no_action(dialect):
    answer = _suggest(
        dialect,
        PartitionOperation.DROP,
        _request(dialect, PartitionOperation.DROP, names=()),
    )
    assert answer.status is SuggestionAnswerStatus.SATISFIED
    assert answer.state is SuggestionValueState.ABSENT
    assert answer.operations == ()


def test_capability_probes_gate_their_operation(dialect, monkeypatch):
    monkeypatch.setattr(dialect, "supports_add_partition", lambda: False)
    answer = _suggest(dialect, PartitionOperation.ADD, _request(dialect, PartitionOperation.ADD))
    assert answer.status is SuggestionAnswerStatus.REFUSED
    _assert_invariants(answer)


def test_create_and_drop_table_are_a_backend_owned_pair(dialect):
    # Oracle's namespace is owner/schema; it declares no catalog level.
    table = Table(dialect, "orders", schema_name="app")
    partition = PartitionBuildRequest(
        PartitionStrategy.RANGE,
        keys=(Column(dialect, "id"),),
        definitions=(_range(dialect, "p0", 100),),
    )
    create = dialect.suggest_create_table(CreateTableRequest(table=table, partition=partition))
    assert type(create) is CreateTableSuggestion
    assert create.inline is True
    assert type(create.partition) is PartitionBuildSuggestion

    drop = dialect.suggest_drop_table(DropTableRequest(table=table))
    assert type(drop) is DropTableSuggestion
    assert drop.inline is True
    assert drop.statements[0].table is table
    assert drop.statements[0].table.schema_name == "app"

    partition_drop = _suggest(
        dialect,
        PartitionOperation.TABLE_DROP,
        PartitionTableDropRequest(PartitionStrategy.RANGE, table=table),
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
        PartitionTableDropRequest(PartitionStrategy.RANGE, table="orders")
