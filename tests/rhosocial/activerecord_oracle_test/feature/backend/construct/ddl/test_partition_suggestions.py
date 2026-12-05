# tests/rhosocial/activerecord_oracle_test/feature/backend/construct/ddl/test_partition_suggestions.py
"""Offline contract tests for the 8 Oracle partition suggestion methods.

No server is needed: the dialect's own formatters render each suggestion's
expression chain, so these tests verify both the tri-state shape and that the
returned nodes are real Oracle statements/clauses rather than hand-built SQL.
Suggestion calls now take one explicit ``PartitionRequest``; the small adapter
below maps the legacy plan-shaped fixtures onto that request. The final test
blocks the retired maintenance modules in ``sys.modules`` to prove the
suggestion mixin is self-contained.
"""

import dataclasses
import importlib
import sys
from datetime import date
from types import SimpleNamespace

import pytest
from rhosocial.activerecord.backend.expression import Column, DropTableStatement
from rhosocial.activerecord.backend.expression.statements import (
    PartitionByHashClause,
    PartitionByListClause,
    PartitionByRangeClause,
    PartitionDefinitionExpression,
)
from rhosocial.activerecord.backend.suggestion import (
    PartitionAddSuggestion,
    PartitionBuildSuggestion,
    PartitionDropSuggestion,
    PartitionFallback,
    PartitionMergeSuggestion,
    PartitionProperty,
    PartitionRequest,
    PartitionRetentionSuggestion,
    PartitionSplitSuggestion,
    PartitionStrategy,
    PartitionSubpartition,
    PartitionTableAlterSuggestion,
    PartitionTableDropSuggestion,
)
from rhosocial.activerecord.backend.suggestion.protocols import (
    PartitionAddSuggestionSupport,
    PartitionBuildSuggestionSupport,
    PartitionDropSuggestionSupport,
    PartitionMergeSuggestionSupport,
    PartitionRetentionSuggestionSupport,
    PartitionSplitSuggestionSupport,
    PartitionTableAlterSuggestionSupport,
    PartitionTableDropSuggestionSupport,
)
from rhosocial.activerecord.base.derivation import partition_suggestion_outcome

from rhosocial.activerecord.backend.impl.oracle.dialect import OracleDialect
from rhosocial.activerecord.backend.impl.oracle.expression.operators.partition_lifecycle import (
    OracleAddPartitionStatement,
    OracleCoalescePartitionExpression,
    OracleDropPartitionStatement,
    OracleMergePartitionsStatement,
    OracleSplitPartitionStatement,
)
from rhosocial.activerecord.backend.impl.oracle.expression.query_parts.partition import (
    OracleIntervalPartitionClause,
    OraclePartitionByHash,
    OraclePartitionByList,
    OraclePartitionByRange,
    OraclePartitionMaxValue,
    OraclePartitionValue,
    OracleReferencePartitionClause,
    OracleSubpartitionClause,
    OracleSubpartitionStrategy,
)
from rhosocial.activerecord.backend.impl.oracle.functions import numtoyminterval
from rhosocial.activerecord.backend.impl.oracle.partition import (
    OraclePartitionPlan,
    OracleRangePolicy,
)


def _strategy(dialect, word):
    """Build a strategy clause for a suggestion call.

    Core has dedicated clause nodes for RANGE / LIST / HASH, which is what
    the suggestion protocol is annotated with. INTERVAL and REFERENCE are
    Oracle-only words with no core clause, so their vocabulary member is
    passed (the suggestion runtime normalises either carrier to one word).
    A word outside the vocabulary -- ``SPATIAL`` -- stays a bare string: it
    is the case that must be declined, and the vocabulary has no member for
    it.
    """
    keys = [Column(dialect, "ID")]
    return {
        "RANGE": PartitionByRangeClause(dialect, keys),
        "LIST": PartitionByListClause(dialect, keys),
        "HASH": PartitionByHashClause(dialect, keys),
        "INTERVAL": PartitionStrategy.INTERVAL,
        "REFERENCE": PartitionStrategy.REFERENCE,
    }.get(word, word)


PROTOCOLS = (
    ("build", PartitionBuildSuggestionSupport, PartitionBuildSuggestion),
    ("add", PartitionAddSuggestionSupport, PartitionAddSuggestion),
    ("drop", PartitionDropSuggestionSupport, PartitionDropSuggestion),
    ("retention", PartitionRetentionSuggestionSupport, PartitionRetentionSuggestion),
    ("table_drop", PartitionTableDropSuggestionSupport, PartitionTableDropSuggestion),
    ("table_alter", PartitionTableAlterSuggestionSupport, PartitionTableAlterSuggestion),
    ("split", PartitionSplitSuggestionSupport, PartitionSplitSuggestion),
    ("merge", PartitionMergeSuggestionSupport, PartitionMergeSuggestion),
)

# The request properties each suggestion reads. A refused answer must explain
# itself and still account for every property the caller requested, without
# inventing properties the caller never asked about.
REQUESTED_PROPERTIES = {
    "build": (
        PartitionProperty.STRATEGY,
        PartitionProperty.KEYS,
        PartitionProperty.DEFINITIONS,
    ),
    "add": (PartitionProperty.TABLE, PartitionProperty.DEFINITIONS),
    "drop": (PartitionProperty.TABLE, PartitionProperty.NAMES),
    "retention": (
        PartitionProperty.STRATEGY,
        PartitionProperty.CUTOFF,
        PartitionProperty.DEFINITIONS,
        PartitionProperty.TABLE,
    ),
    "table_drop": (PartitionProperty.TABLE,),
    "table_alter": (PartitionProperty.TABLE, PartitionProperty.STRATEGY),
    "split": (PartitionProperty.TABLE, PartitionProperty.SOURCE, PartitionProperty.TARGET),
    "merge": (PartitionProperty.STRATEGY,),
}


def _request(intent, strategy, plan=None):
    """Build the explicit request for ``intent`` from a legacy plan fixture.

    The suggestion protocols take one ``PartitionRequest`` now. This adapter
    copies the known plan fields into the matching intent constructor and
    narrows ``requested`` to the properties the contract assertions expect.
    Oracle-only extras ride on the request's typed fields where the
    constructor exposes one (``subpartition``, ``interval``, ``source``); a
    split's AT boundary and a merge's source names keep using ``partitions``
    and ``names``, the buckets the constructors give them.
    """
    plan = plan or {}
    requested = REQUESTED_PROPERTIES[intent]
    if intent == "build":
        request = PartitionRequest.for_build(
            strategy,
            keys=plan.get("keys", ()),
            definitions=plan.get("definitions", ()),
            count=plan.get("partitions_count"),
            subpartition=plan.get("subpartition"),
            interval=plan.get("interval"),
            source=plan.get("fk_constraint"),
            requested=requested,
        )
        return request
    if intent == "add":
        return PartitionRequest.for_add(
            strategy,
            table=plan.get("table"),
            definitions=plan.get("definitions", ()),
            requested=requested,
        )
    if intent == "drop":
        return PartitionRequest.for_drop(
            strategy,
            table=plan.get("table"),
            names=plan.get("names", ()),
            requested=requested,
        )
    if intent == "split":
        request = PartitionRequest.for_split(
            strategy,
            table=plan.get("table"),
            source=plan.get("partition"),
            target=plan.get("into", ()),
            requested=requested,
        )
        if "at_values" in plan:
            request = dataclasses.replace(request, partitions=tuple(plan["at_values"]))
        return request
    if intent == "merge":
        request = PartitionRequest.for_merge(
            strategy,
            table=plan.get("table"),
            target=plan.get("into", ()),
            requested=requested,
        )
        if "names" in plan:
            request = dataclasses.replace(request, names=tuple(plan["names"]))
        return request
    if intent == "retention":
        return PartitionRequest.for_retention(
            strategy,
            table=plan.get("table"),
            definitions=plan.get("definitions", ()),
            cutoff=plan.get("cutoff"),
            requested=requested,
        )
    if intent == "table_alter":
        return PartitionRequest.for_table_alter(
            strategy,
            table=plan.get("table"),
            count=plan.get("count", plan.get("partitions_count")),
            requested=requested,
        )
    if intent == "table_drop":
        return PartitionRequest.for_table_drop(
            strategy,
            table=plan.get("table"),
            requested=requested,
        )
    raise AssertionError(f"unknown partition suggestion intent: {intent!r}")


@pytest.fixture
def dialect():
    return OracleDialect(version=(23, 1, 0))


def _range(dialect, name, bound):
    return PartitionDefinitionExpression(
        dialect, name=name, less_than=[OraclePartitionValue(dialect, bound)]
    )


def _list(dialect, name, value):
    return PartitionDefinitionExpression(
        dialect, name=name, in_values=[OraclePartitionValue(dialect, value)]
    )


def _maxvalue(dialect, name):
    return PartitionDefinitionExpression(
        dialect, name=name, less_than=[OraclePartitionMaxValue(dialect)]
    )


def _sql(operations):
    return " ".join(expr.to_sql()[0] for expr in operations)


def test_dialect_satisfies_all_eight_protocols(dialect):
    for _name, protocol, _dataclass in PROTOCOLS:
        assert isinstance(dialect, protocol)


def test_suggestion_values_are_frozen_dataclasses(dialect):
    for name, _protocol, cls in PROTOCOLS:
        suggestion = getattr(dialect, f"suggest_partition_{name}")(
            _request(name, _strategy(dialect, "RANGE"))
        )
        assert isinstance(suggestion, cls)
        assert dataclasses.is_dataclass(suggestion)
        with pytest.raises(dataclasses.FrozenInstanceError):
            suggestion.operations = False


def test_build_returns_real_partition_by_clauses(dialect):
    definitions = [_range(dialect, "P1", 100), _range(dialect, "P2", 200)]
    cases = (
        (_strategy(dialect, "RANGE"), {"definitions": definitions}, OraclePartitionByRange),
        (
            _strategy(dialect, "LIST"),
            {"definitions": [_list(dialect, "P1", "a"), _list(dialect, "P2", "b")]},
            OraclePartitionByList,
        ),
        (_strategy(dialect, "HASH"), {"partitions_count": 4}, OraclePartitionByHash),
    )
    for strategy, extra, clause_class in cases:
        plan = {"keys": [Column(dialect, "ID")], **extra}
        suggestion = dialect.suggest_partition_build(_request("build", strategy, plan))
        assert len(suggestion.operations) == 1
        assert isinstance(suggestion.operations[0], clause_class)
        assert "PARTITION BY" in _sql(suggestion.operations)

    interval = dialect.suggest_partition_build(
        _request(
            "build",
            _strategy(dialect, "INTERVAL"),
            {
                "keys": [Column(dialect, "CREATED_AT")],
                "interval": numtoyminterval(dialect, 1, "MONTH"),
                "definitions": [_range(dialect, "P1", 100)],
            },
        )
    )
    assert isinstance(interval.operations[0], OracleIntervalPartitionClause)
    assert "INTERVAL (" in _sql(interval.operations)

    # The typed ``interval`` field is what makes that work; a legacy caller
    # that still carries the expression in ``partitions`` gets the same clause.
    legacy_interval = dataclasses.replace(
        _request(
            "build",
            _strategy(dialect, "INTERVAL"),
            {
                "keys": [Column(dialect, "CREATED_AT")],
                "definitions": [_range(dialect, "P1", 100)],
            },
        ),
        partitions=(numtoyminterval(dialect, 1, "MONTH"),),
    )
    assert "INTERVAL (" in _sql(dialect.suggest_partition_build(legacy_interval).operations)

    # A typed interval that is not an expression is declined, not ignored.
    assert (
        dialect.suggest_partition_build(
            _request(
                "build",
                _strategy(dialect, "INTERVAL"),
                {
                    "keys": [Column(dialect, "CREATED_AT")],
                    "interval": "1 MONTH",
                    "definitions": [_range(dialect, "P1", 100)],
                },
            )
        ).operations
        is False
    )

    reference = dialect.suggest_partition_build(
        _request("build", _strategy(dialect, "REFERENCE"), {"fk_constraint": "FK_PARENT"})
    )
    assert isinstance(reference.operations[0], OracleReferencePartitionClause)
    assert "PARTITION BY REFERENCE" in _sql(reference.operations)

    # ``for_build`` exposes the constraint name as its ``source`` field, so
    # no caller needs to rewrite the request after construction.
    assert (
        dialect.suggest_partition_build(
            PartitionRequest.for_build(
                PartitionStrategy.REFERENCE,
                source="FK_PARENT",
                requested=REQUESTED_PROPERTIES["build"],
            )
        )
        .operations[0]
        .fk_constraint
        == "FK_PARENT"
    )


def test_build_renders_the_typed_subpartition_declaration(dialect):
    """The request's typed ``subpartition`` becomes the SUBPARTITION BY clause.

    Column names are turned into ``Column`` nodes, the count renders
    ``SUBPARTITIONS n``, and the composite clause is the same node a caller
    would build by hand.
    """
    suggestion = dialect.suggest_partition_build(
        _request(
            "build",
            _strategy(dialect, "RANGE"),
            {
                "keys": [Column(dialect, "CREATED_AT")],
                "definitions": [_range(dialect, "P1", date(2026, 2, 1))],
                "subpartition": PartitionSubpartition(
                    strategy=PartitionStrategy.HASH,
                    keys=("ID",),
                    count=2,
                ),
            },
        )
    )
    assert suggestion.operations
    sql = _sql(suggestion.operations)
    assert 'PARTITION BY RANGE ("CREATED_AT")' in sql
    assert 'SUBPARTITION BY HASH ("ID") SUBPARTITIONS 2' in sql


def test_build_accepts_a_ready_legacy_subpartition_clause(dialect):
    """The legacy route still passes a built ``OracleSubpartitionClause``.

    A caller that still carries a ready clause under the plan's
    ``subpartition_by`` key -- rather than the request's typed field -- gets
    it back unchanged, so old plan shapes render the same SUBPARTITION BY.
    """
    clause = OracleSubpartitionClause(
        dialect,
        OracleSubpartitionStrategy.LIST,
        keys=[Column(dialect, "REGION")],
    )
    plan = SimpleNamespace(
        strategy=_strategy(dialect, "RANGE"),
        requested=REQUESTED_PROPERTIES["build"],
        keys=[Column(dialect, "CREATED_AT")],
        definitions=[_range(dialect, "P1", date(2026, 2, 1))],
        subpartition=None,
        subpartition_by=clause,
        partitions=(),
        count=None,
        source=None,
        interval=None,
    )
    suggestion = dialect.suggest_partition_build(plan)
    assert suggestion.operations
    assert 'SUBPARTITION BY LIST ("REGION")' in _sql(suggestion.operations)


def test_build_subpartition_strategy_oracle_cannot_spell_is_dropped(dialect):
    """A subpartition strategy Oracle has no SUBPARTITION BY for is dropped.

    The parent clause still renders: the request declared no subpartitioning
    this engine can express, which is the documented meaning of a declined
    conversion.
    """
    suggestion = dialect.suggest_partition_build(
        _request(
            "build",
            _strategy(dialect, "RANGE"),
            {
                "keys": [Column(dialect, "CREATED_AT")],
                "definitions": [_range(dialect, "P1", 1)],
                "subpartition": PartitionSubpartition(
                    strategy=PartitionStrategy.INTERVAL, keys=("ID",)
                ),
            },
        )
    )
    assert suggestion.operations
    assert "SUBPARTITION" not in _sql(suggestion.operations)


def test_build_carries_a_composite_key(dialect):
    """A multi-column key request renders ``PARTITION BY RANGE ("A", "B")``."""
    suggestion = dialect.suggest_partition_build(
        _request(
            "build",
            _strategy(dialect, "RANGE"),
            {
                "keys": [Column(dialect, "TENANT_ID"), Column(dialect, "CREATED_AT")],
                "definitions": [_range(dialect, "P1", date(2026, 2, 1))],
            },
        )
    )
    assert suggestion.operations
    assert 'PARTITION BY RANGE ("TENANT_ID", "CREATED_AT")' in _sql(suggestion.operations)


def test_build_declines_unknown_or_incomplete_plan(dialect):
    assert dialect.suggest_partition_build(_request("build", "SPATIAL")).operations is False
    assert (
        dialect.suggest_partition_build(_request("build", _strategy(dialect, "RANGE"))).operations
        is False
    )
    assert (
        dialect.suggest_partition_build(
            _request(
                "build",
                _strategy(dialect, "INTERVAL"),
                {"keys": [Column(dialect, "C")]},
            )
        ).operations
        is False
    )
    assert (
        dialect.suggest_partition_build(
            _request("build", _strategy(dialect, "REFERENCE"))
        ).operations
        is False
    )


def test_table_drop_is_drop_table_statement(dialect):
    suggestion = dialect.suggest_partition_table_drop(
        _request("table_drop", _strategy(dialect, "RANGE"), {"table": "T"})
    )
    assert len(suggestion.operations) == 1
    assert isinstance(suggestion.operations[0], DropTableStatement)
    assert _sql(suggestion.operations).upper().startswith("DROP TABLE")
    assert (
        dialect.suggest_partition_table_drop(
            _request("table_drop", _strategy(dialect, "RANGE"))
        ).operations
        is False
    )


def test_table_alter_coalesces_hash_and_declines_the_rest(dialect):
    """HASH is the one strategy Oracle can shrink in place."""
    suggestion = dialect.suggest_partition_table_alter(
        _request("table_alter", _strategy(dialect, "HASH"), {"table": "BUCKETS"})
    )
    assert len(suggestion.operations) == 1
    assert isinstance(suggestion.operations[0], OracleCoalescePartitionExpression)
    assert _sql(suggestion.operations) == 'ALTER TABLE "BUCKETS" COALESCE PARTITION'

    single = dialect.suggest_partition_table_alter(
        _request("table_alter", _strategy(dialect, "HASH"), {"table": "BUCKETS", "count": 1})
    )
    assert _sql(single.operations) == 'ALTER TABLE "BUCKETS" COALESCE PARTITION'

    # Oracle's clause takes no target count, so any other count is declined
    # rather than silently reduced to a single coalesce.
    for count in (2, 0, -1, 1.5, "2", True):
        assert (
            dialect.suggest_partition_table_alter(
                _request(
                    "table_alter", _strategy(dialect, "HASH"), {"table": "BUCKETS", "count": count}
                )
            ).operations
            is False
        )

    for word in ("RANGE", "LIST", "INTERVAL", "REFERENCE"):
        assert (
            dialect.suggest_partition_table_alter(
                _request("table_alter", _strategy(dialect, word), {"table": "BUCKETS"})
            ).operations
            is False
        )

    old = OracleDialect(version=(10, 0, 0))
    assert (
        old.suggest_partition_table_alter(
            _request("table_alter", _strategy(old, "HASH"), {"table": "BUCKETS"})
        ).operations
        is False
    )


def test_add_returns_one_add_partition_per_definition(dialect):
    suggestion = dialect.suggest_partition_add(
        _request(
            "add",
            _strategy(dialect, "RANGE"),
            {"table": "T", "definitions": [_range(dialect, "P1", 100), _range(dialect, "P2", 200)]},
        )
    )
    assert len(suggestion.operations) == 2
    assert all(isinstance(op, OracleAddPartitionStatement) for op in suggestion.operations)
    assert "ADD PARTITION" in _sql(suggestion.operations)
    assert (
        dialect.suggest_partition_add(
            _request("add", _strategy(dialect, "RANGE"), {"table": "T"})
        ).operations
        is False
    )
    assert (
        dialect.suggest_partition_add(
            _request(
                "add",
                _strategy(dialect, "REFERENCE"),
                {"table": "T", "definitions": [_range(dialect, "P1", 100)]},
            )
        ).operations
        is False
    )


def test_drop_by_name_and_tri_state(dialect):
    suggestion = dialect.suggest_partition_drop(
        _request("drop", _strategy(dialect, "RANGE"), {"table": "T", "names": ["P0", "P1"]})
    )
    assert all(isinstance(op, OracleDropPartitionStatement) for op in suggestion.operations)
    assert "DROP PARTITION" in _sql(suggestion.operations)
    assert (
        dialect.suggest_partition_drop(
            _request("drop", _strategy(dialect, "RANGE"), {"table": "T"})
        ).operations
        is None
    )
    assert (
        dialect.suggest_partition_drop(
            _request("drop", _strategy(dialect, "REFERENCE"), {"table": "T", "names": ["P0"]})
        ).operations
        is False
    )


def test_split_returns_a_real_split_statement(dialect):
    suggestion = dialect.suggest_partition_split(
        _request(
            "split",
            _strategy(dialect, "RANGE"),
            {
                "table": "T",
                "partition": "P0",
                "at_values": [OraclePartitionValue(dialect, 150)],
                "into": [_range(dialect, "P0", 150), _range(dialect, "P1", 200)],
            },
        )
    )
    assert len(suggestion.operations) == 1
    assert isinstance(suggestion.operations[0], OracleSplitPartitionStatement)
    assert "SPLIT PARTITION" in _sql(suggestion.operations)
    assert (
        dialect.suggest_partition_split(
            _request("split", _strategy(dialect, "RANGE"), {"table": "T"})
        ).operations
        is False
    )


def test_merge_returns_a_real_merge_statement(dialect):
    suggestion = dialect.suggest_partition_merge(
        _request(
            "merge",
            _strategy(dialect, "RANGE"),
            {
                "table": "T",
                "names": ["P0", "P1"],
                "into": [_range(dialect, "P01", 200)],
            },
        )
    )
    assert len(suggestion.operations) == 1
    assert isinstance(suggestion.operations[0], OracleMergePartitionsStatement)
    assert "MERGE PARTITIONS" in _sql(suggestion.operations)
    assert (
        dialect.suggest_partition_merge(
            _request("merge", _strategy(dialect, "RANGE"), {"table": "T"})
        ).operations
        is False
    )


def test_retention_drops_old_partitions_but_never_maxvalue(dialect):
    definitions = [
        _range(dialect, "P0", date(2026, 1, 1)),
        _range(dialect, "P1", date(2026, 2, 1)),
        _maxvalue(dialect, "PMAX"),
    ]
    suggestion = dialect.suggest_partition_retention(
        _request(
            "retention",
            _strategy(dialect, "RANGE"),
            {"table": "T", "definitions": definitions, "cutoff": date(2026, 2, 1)},
        )
    )
    assert all(isinstance(op, OracleDropPartitionStatement) for op in suggestion.operations)
    assert [op.partition_name for op in suggestion.operations] == ["P0", "P1"]
    assert "PMAX" not in _sql(suggestion.operations)

    nothing = dialect.suggest_partition_retention(
        _request(
            "retention",
            _strategy(dialect, "RANGE"),
            {"table": "T", "definitions": definitions, "cutoff": date(2025, 1, 1)},
        )
    )
    assert nothing.operations is None
    assert (
        dialect.suggest_partition_retention(
            _request("retention", _strategy(dialect, "LIST"), {"table": "T"})
        ).operations
        is False
    )


def test_retention_compares_high_value_of_a_real_plan(dialect):
    plan = OraclePartitionPlan(
        parent="EVENTS",
        method="RANGE",
        columns="CREATED_AT",
        policy=OracleRangePolicy(
            bounds=(
                (date(2026, 1, 1), date(2026, 2, 1)),
                (date(2026, 2, 1), date(2026, 3, 1)),
            ),
            maxvalue=True,
        ),
    )
    request = _request(
        "retention",
        _strategy(dialect, "RANGE"),
        {"table": "EVENTS", "cutoff": date(2026, 2, 1)},
    )
    request = dataclasses.replace(
        request, partitions=tuple(plan.iter_specs(through=date(2026, 2, 1)))
    )
    suggestion = dialect.suggest_partition_retention(request)
    names = [op.partition_name for op in suggestion.operations]
    assert "EVENTS_2026_01_01" in names
    assert "EVENTS_maxvalue" not in names
    assert all("maxvalue" not in name.lower() for name in names)


def test_suggestions_work_with_maintenance_modules_blocked(dialect, monkeypatch):
    """The mixin must not depend on the retired maintenance/report modules."""
    module_names = (
        "rhosocial.activerecord.backend.impl.oracle.partition.maintenance",
        "rhosocial.activerecord.backend.impl.oracle.partition.report",
    )
    for name in module_names:
        monkeypatch.setitem(sys.modules, name, None)

    package = importlib.import_module("rhosocial.activerecord.backend.impl.oracle.suggestion")
    importlib.reload(package)
    for name in (
        "_common",
        "partition_add_suggestion",
        "partition_build_suggestion",
        "partition_drop_suggestion",
        "partition_merge_suggestion",
        "partition_retention_suggestion",
        "partition_split_suggestion",
        "partition_table_alter_suggestion",
        "partition_table_drop_suggestion",
    ):
        module = importlib.import_module(f"{package.__name__}.{name}")
        importlib.reload(module)
    assert dialect.suggest_partition_build(
        _request(
            "build",
            _strategy(dialect, "RANGE"),
            {"keys": [Column(dialect, "ID")], "definitions": [_range(dialect, "P1", 1)]},
        )
    ).operations
    assert dialect.suggest_partition_add(
        _request(
            "add",
            _strategy(dialect, "RANGE"),
            {"table": "T", "definitions": [_range(dialect, "P1", 1)]},
        )
    ).operations
    assert dialect.suggest_partition_drop(
        _request("drop", _strategy(dialect, "RANGE"), {"table": "T", "names": ["P1"]})
    ).operations
    assert (
        dialect.suggest_partition_retention(
            _request(
                "retention",
                _strategy(dialect, "RANGE"),
                {
                    "table": "T",
                    "definitions": [_range(dialect, "P1", 1)],
                    "cutoff": date(2026, 1, 1),
                },
            )
        ).operations
        is not None
    )


# --- refusal reasons and property reports ---------------------------------

REFUSAL_CASES = (
    ("build", "SPATIAL", {}),
    ("build", "RANGE", {}),
    ("build", "REFERENCE", {}),
    ("add", "RANGE", {"table": "T"}),
    ("add", "REFERENCE", {"table": "T"}),
    ("drop", "REFERENCE", {"table": "T", "names": ["P0"]}),
    ("retention", "LIST", {"table": "T"}),
    ("retention", "RANGE", {"table": "T"}),
    ("table_drop", "RANGE", {}),
    ("table_alter", "RANGE", {"table": "BUCKETS"}),
    ("table_alter", "HASH", {"table": "BUCKETS", "count": 2}),
    ("split", "RANGE", {"table": "T"}),
    ("split", "REFERENCE", {"table": "T"}),
    ("merge", "RANGE", {"table": "T"}),
    ("merge", "REFERENCE", {"table": "T", "names": ["P0", "P1"]}),
)


@pytest.mark.parametrize("intent,word,plan", REFUSAL_CASES)
def test_refusals_explain_themselves_and_cover_requested_properties(dialect, intent, word, plan):
    strategy = _strategy(dialect, word)
    request = _request(intent, strategy, plan)
    suggestion = getattr(dialect, f"suggest_partition_{intent}")(request)
    assert suggestion.operations is False
    assert suggestion.reason.strip()

    requested = REQUESTED_PROPERTIES[intent]
    reports = suggestion.property_reports
    # Reported names are exactly the requested ones, in request order.
    assert tuple(report.name for report in reports) == requested
    # A property that was not honoured must say why.
    for report in reports:
        assert report.honoured or report.reason.strip()

    outcome = partition_suggestion_outcome(dialect, intent, request)
    assert outcome.state == "unsupported"
    assert outcome.reason == suggestion.reason
    assert outcome.property_reports == reports
    assert outcome.reports_cover(requested)


def test_accepted_answers_report_every_requested_property(dialect):
    definitions = [_range(dialect, "P1", 100), _range(dialect, "P2", 200)]
    dated_definitions = [
        _range(dialect, "P1", date(2026, 1, 1)),
        _range(dialect, "P2", date(2026, 2, 1)),
    ]
    cases = {
        "build": (
            _strategy(dialect, "RANGE"),
            {"keys": [Column(dialect, "ID")], "definitions": definitions},
        ),
        "add": (_strategy(dialect, "RANGE"), {"table": "T", "definitions": definitions}),
        "drop": (_strategy(dialect, "RANGE"), {"table": "T", "names": ["P0"]}),
        "retention": (
            _strategy(dialect, "RANGE"),
            {"table": "T", "definitions": dated_definitions, "cutoff": date(2026, 2, 1)},
        ),
        "table_drop": (_strategy(dialect, "RANGE"), {"table": "T"}),
        "table_alter": (_strategy(dialect, "HASH"), {"table": "T"}),
        "split": (
            _strategy(dialect, "RANGE"),
            {
                "table": "T",
                "partition": "P0",
                "at_values": [OraclePartitionValue(dialect, 150)],
                "into": definitions,
            },
        ),
        "merge": (
            _strategy(dialect, "RANGE"),
            {"table": "T", "names": ["P0", "P1"], "into": [_range(dialect, "P01", 200)]},
        ),
    }
    for intent, (strategy, plan) in cases.items():
        answer = getattr(dialect, f"suggest_partition_{intent}")(_request(intent, strategy, plan))
        assert answer.operations
        assert answer.reason == ""
        requested = REQUESTED_PROPERTIES[intent]
        assert tuple(report.name for report in answer.property_reports) == requested
        assert all(report.honoured for report in answer.property_reports)
        assert answer.alternatives == ()


def test_table_alter_refusal_names_the_rebuild_alternative(dialect):
    answer = dialect.suggest_partition_table_alter(
        _request("table_alter", _strategy(dialect, "RANGE"), {"table": "T"})
    )
    assert answer.operations is False
    assert answer.reason.strip()
    assert answer.alternatives == (PartitionFallback.REBUILD,)


def test_successful_answers_never_report_unrequested_properties(dialect):
    # A hash build sized by partitions_count did not read named definitions, so
    # "definitions" is requested-but-not-honoured, while nothing else is added.
    answer = dialect.suggest_partition_build(
        _request(
            "build",
            _strategy(dialect, "HASH"),
            {"keys": [Column(dialect, "ID")], "partitions_count": 4},
        )
    )
    assert answer.operations
    reports = answer.property_reports
    assert tuple(report.name for report in reports) == REQUESTED_PROPERTIES["build"]
    by_name = {report.name: report for report in reports}
    assert by_name["strategy"].honoured
    assert by_name["keys"].honoured
    assert not by_name["definitions"].honoured
    assert by_name["definitions"].reason.strip()
