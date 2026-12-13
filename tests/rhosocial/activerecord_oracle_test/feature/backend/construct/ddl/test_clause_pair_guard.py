# tests/rhosocial/activerecord_oracle_test/feature/backend/construct/ddl/test_clause_pair_guard.py
"""Guard: every clause pair the Oracle dialect consumes distinguishes four states.

The expressiveness round gave each two-spelling clause one parameter per
spelling.  For every pair this backend consumes, the four API states must be
pairwise distinguishable:

* neither parameter set -- no spelling is emitted (or, for a mandatory clause,
  construction is refused by ``ValueError``);
* the positive parameter set -- the positive spelling is emitted;
* the negative parameter set -- the negative spelling is emitted;
* both set -- refused by ``ValueError``: at construction for clauses that
  still judge there, at render time for expressions whose backend formatter
  opts into the core ``validate()`` method.

A formatter that reads only one side of a pair makes the two states render the
same SQL; a node that still defaults one side makes "unspecified" collide with a
spelling.  Either defect turns this file red by name, with the rendered SQL as
evidence.

The guard was run against the unmodified backend first (its RED output is
recorded in the round's plan directory); it is green after the change.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, Optional, Tuple

import pytest

from rhosocial.activerecord.backend.expression.value_types.parameter import Parameter
from rhosocial.activerecord.backend.expression.objects import (
    MaterializedView,
    Sequence,
    Table,
    Type,
    View,
)
from rhosocial.activerecord.backend.expression.statements import (
    AlterSequenceStatement,
    CreateMaterializedViewStatement,
    CreateSequenceStatement,
    CreateTypeStatement,
    DropMaterializedViewStatement,
    DropTableStatement,
    DropViewStatement,
    ForeignKeyConstraint,
    IdentityClause,
    QueryStatement,
    RefreshMaterializedViewStatement,
    TableConstraint,
    TableCheckConstraint,
    TruncateStatement,
)
from rhosocial.activerecord.backend.impl.oracle.dialect import OracleDialect
from rhosocial.activerecord.backend.impl.oracle.expression.operators.alter_table import (
    OracleReadOnlyAction,
    OracleRowMovementAction,
)
from rhosocial.activerecord.backend.impl.oracle.expression.statements.ddl.type import (
    OracleAlterTypeFinalAction,
    OracleAlterTypeInstantiableAction,
    OracleCreateTypeBodyStatement,
    OracleObjectTypeDefinition,
    OracleVarrayTypeDefinition,
)
from rhosocial.activerecord.backend.impl.oracle.expression.statements.materialized_view import (
    OracleCreateMaterializedViewStatement,
)
from rhosocial.activerecord.backend.impl.oracle.expression.statements.sequence import (
    OracleCreateSequenceStatement,
)


def _dialect() -> OracleDialect:
    return OracleDialect(version=(19, 0, 0))


def _query(dialect: OracleDialect) -> QueryStatement:
    """One row over nothing.

    An inlined literal: Oracle's DDL statements never carry bind variables,
    so a binding one would be refused before the server sees it (DPY-4009).
    """
    return QueryStatement(dialect, select=[Parameter(dialect, 1, inline=True)])


@dataclass(frozen=True)
class PairSite:
    """One clause pair consumed by this dialect, in its four API states."""

    name: str
    build: Callable[[OracleDialect, Dict[str, Any]], Any]
    states: Dict[str, Dict[str, Any]]
    mandatory: bool = False
    a_render: Optional[str] = None
    b_render: Optional[str] = None
    a_refuse: Optional[str] = None
    b_refuse: Optional[str] = None
    none_forbidden: Tuple[str, ...] = field(default_factory=tuple)
    #: Where the both-set refusal lands. Core sequence/identity expressions
    #: collect both spellings and are refused by the backend formatter at
    #: render time; clauses that still judge at construction refuse there.
    both_phase: str = "construct"


def _outcome(site: PairSite, dialect: OracleDialect, state: str) -> Tuple:
    try:
        expr = site.build(dialect, dict(site.states[state]))
    except Exception as exc:  # noqa: BLE001 - the exception is the evidence
        return ("construct", type(exc).__name__, str(exc))
    try:
        sql, _params = expr.to_sql()
    except Exception as exc:  # noqa: BLE001
        return ("render-error", type(exc).__name__, str(exc))
    return ("render", sql)


def _assert_side(site_name: str, side: str, outcome: Tuple, render: Optional[str], refuse: Optional[str]) -> None:
    if refuse is not None:
        assert outcome[0] == "render-error", (
            f"{site_name}: {side} must be refused by name, got {outcome!r}"
        )
        assert outcome[1] == "UnsupportedFeatureError", (
            f"{site_name}: {side} must refuse with UnsupportedFeatureError, "
            f"got {outcome!r}"
        )
        assert refuse in outcome[2], (
            f"{site_name}: {side} refusal must name {refuse!r}, got {outcome[2]!r}"
        )
        return
    assert render is not None, f"{site_name}: {side} has no expectation"
    assert outcome[0] == "render", (
        f"{site_name}: {side} must render, got {outcome!r}"
    )
    assert re.search(render, outcome[1]), (
        f"{site_name}: {side} must render /{render}/, got {outcome[1]!r}"
    )


SITES = (
    # ------------------------------------------------ core sequence via oracle
    PairSite(
        "CreateSequenceStatement cycle/no_cycle",
        lambda d, kw: CreateSequenceStatement(d, Sequence(d, "s"), **kw),
        {"none": {}, "a": {"cycle": True}, "b": {"no_cycle": True}, "both": {"cycle": True, "no_cycle": True}},
        both_phase="render-error",
        a_render=r"(?<!NO)CYCLE",
        b_render=r"NOCYCLE",
        none_forbidden=(r"(?<!NO)CYCLE", r"NOCYCLE"),
    ),
    PairSite(
        "CreateSequenceStatement order/no_order",
        lambda d, kw: CreateSequenceStatement(d, Sequence(d, "s"), **kw),
        {"none": {}, "a": {"order": True}, "b": {"no_order": True}, "both": {"order": True, "no_order": True}},
        both_phase="render-error",
        a_render=r"(?<!NO)ORDER",
        b_render=r"NOORDER",
        none_forbidden=(r"(?<!NO)ORDER", r"NOORDER"),
    ),
    PairSite(
        "CreateSequenceStatement cache/no_cache",
        lambda d, kw: CreateSequenceStatement(d, Sequence(d, "s"), **kw),
        {"none": {}, "a": {"cache": 10}, "b": {"no_cache": True}, "both": {"cache": 10, "no_cache": True}},
        both_phase="render-error",
        a_render=r"(?<!NO)CACHE 10",
        b_render=r"NOCACHE",
        none_forbidden=(r"(?<!NO)CACHE", r"NOCACHE"),
    ),
    PairSite(
        "AlterSequenceStatement cycle/no_cycle",
        lambda d, kw: AlterSequenceStatement(d, Sequence(d, "s"), **kw),
        {"none": {}, "a": {"cycle": True}, "b": {"no_cycle": True}, "both": {"cycle": True, "no_cycle": True}},
        both_phase="render-error",
        a_render=r"(?<!NO)CYCLE",
        b_render=r"NOCYCLE",
        none_forbidden=(r"(?<!NO)CYCLE", r"NOCYCLE"),
    ),
    PairSite(
        "AlterSequenceStatement order/no_order",
        lambda d, kw: AlterSequenceStatement(d, Sequence(d, "s"), **kw),
        {"none": {}, "a": {"order": True}, "b": {"no_order": True}, "both": {"order": True, "no_order": True}},
        both_phase="render-error",
        a_render=r"(?<!NO)ORDER",
        b_render=r"NOORDER",
        none_forbidden=(r"(?<!NO)ORDER", r"NOORDER"),
    ),
    PairSite(
        "AlterSequenceStatement cache/no_cache",
        lambda d, kw: AlterSequenceStatement(d, Sequence(d, "s"), **kw),
        {"none": {}, "a": {"cache": 10}, "b": {"no_cache": True}, "both": {"cache": 10, "no_cache": True}},
        both_phase="render-error",
        a_render=r"(?<!NO)CACHE 10",
        b_render=r"NOCACHE",
        none_forbidden=(r"(?<!NO)CACHE", r"NOCACHE"),
    ),
    # --------------------------------------------------- core identity via oracle
    PairSite(
        "IdentityClause cycle/no_cycle",
        lambda d, kw: IdentityClause(d, **kw),
        {"none": {}, "a": {"cycle": True}, "b": {"no_cycle": True}, "both": {"cycle": True, "no_cycle": True}},
        both_phase="render-error",
        a_render=r"(?<!NO)CYCLE\)",
        b_render=r"NOCYCLE\)",
        none_forbidden=(r"(?<!NO)CYCLE", r"NOCYCLE"),
    ),
    PairSite(
        "IdentityClause order/no_order",
        lambda d, kw: IdentityClause(d, **kw),
        {"none": {}, "a": {"order": True}, "b": {"no_order": True}, "both": {"order": True, "no_order": True}},
        both_phase="render-error",
        a_render=r"(?<!NO)ORDER\)",
        b_render=r"NOORDER\)",
        none_forbidden=(r"(?<!NO)ORDER", r"NOORDER"),
    ),
    PairSite(
        "IdentityClause cache/no_cache",
        lambda d, kw: IdentityClause(d, **kw),
        {"none": {}, "a": {"cache": 10}, "b": {"no_cache": True}, "both": {"cache": 10, "no_cache": True}},
        both_phase="render-error",
        a_render=r"(?<!NO)CACHE 10\)",
        b_render=r"NOCACHE\)",
        none_forbidden=(r"(?<!NO)CACHE", r"NOCACHE"),
    ),
    # --------------------------------------------------------- core truncate
    PairSite(
        "TruncateStatement cascade/restrict",
        lambda d, kw: TruncateStatement(d, Table(d, "t"), **kw),
        {"none": {}, "a": {"cascade": True}, "b": {"restrict": True}, "both": {"cascade": True, "restrict": True}},
        a_refuse="TRUNCATE CASCADE",
        b_refuse="TRUNCATE RESTRICT",
        none_forbidden=(r"CASCADE", r"RESTRICT"),
    ),
    PairSite(
        "TruncateStatement restart_identity/continue_identity",
        lambda d, kw: TruncateStatement(d, Table(d, "t"), **kw),
        {
            "none": {},
            "a": {"restart_identity": True},
            "b": {"continue_identity": True},
            "both": {"restart_identity": True, "continue_identity": True},
        },
        a_refuse="TRUNCATE RESTART IDENTITY",
        b_refuse="TRUNCATE CONTINUE IDENTITY",
        none_forbidden=(r"RESTART IDENTITY", r"CONTINUE IDENTITY"),
    ),
    # ------------------------------------------------------------ core drops
    PairSite(
        "DropViewStatement cascade/restrict",
        lambda d, kw: DropViewStatement(d, View(d, "v"), **kw),
        {"none": {}, "a": {"cascade": True}, "b": {"restrict": True}, "both": {"cascade": True, "restrict": True}},
        a_refuse="DROP VIEW CASCADE",
        b_refuse="DROP VIEW RESTRICT",
        none_forbidden=(r"CASCADE", r"RESTRICT"),
    ),
    PairSite(
        "DropMaterializedViewStatement cascade/restrict",
        lambda d, kw: DropMaterializedViewStatement(d, MaterializedView(d, "mv"), **kw),
        {"none": {}, "a": {"cascade": True}, "b": {"restrict": True}, "both": {"cascade": True, "restrict": True}},
        a_refuse="DROP MATERIALIZED VIEW CASCADE",
        b_refuse="DROP MATERIALIZED VIEW RESTRICT",
        none_forbidden=(r"CASCADE", r"RESTRICT"),
    ),
    PairSite(
        "DropTableStatement cascade/restrict",
        lambda d, kw: DropTableStatement(d, Table(d, "t"), **kw),
        {"none": {}, "a": {"cascade": True}, "b": {"restrict": True}, "both": {"cascade": True, "restrict": True}},
        a_render=r"CASCADE CONSTRAINTS",
        b_refuse="DROP TABLE ... RESTRICT",
        none_forbidden=(r"CASCADE", r"RESTRICT"),
    ),
    # --------------------------------------------------- materialized views
    PairSite(
        "CreateMaterializedViewStatement with_data/no_data",
        lambda d, kw: CreateMaterializedViewStatement(d, MaterializedView(d, "mv"), _query(d), **kw),
        {"none": {}, "a": {"with_data": True}, "b": {"no_data": True}, "both": {"with_data": True, "no_data": True}},
        a_render=r"BUILD IMMEDIATE",
        b_render=r"BUILD DEFERRED",
        none_forbidden=(r"BUILD IMMEDIATE", r"BUILD DEFERRED"),
    ),
    PairSite(
        "RefreshMaterializedViewStatement with_data/no_data",
        lambda d, kw: RefreshMaterializedViewStatement(d, MaterializedView(d, "mv"), **kw),
        {"none": {}, "a": {"with_data": True}, "b": {"no_data": True}, "both": {"with_data": True, "no_data": True}},
        a_refuse="REFRESH MATERIALIZED VIEW WITH DATA",
        b_refuse="REFRESH MATERIALIZED VIEW WITH NO DATA",
        none_forbidden=(r"WITH DATA", r"WITH NO DATA"),
    ),
    # ------------------------------------------------------- core constraints
    PairSite(
        "ForeignKeyConstraint deferrable/not_deferrable",
        lambda d, kw: ForeignKeyConstraint(
            d, columns=["a"], foreign_key_table=Table(d, "t2"), foreign_key_columns=["b"], **kw
        ),
        {
            "none": {},
            "a": {"deferrable": True},
            "b": {"not_deferrable": True},
            "both": {"deferrable": True, "not_deferrable": True},
        },
        a_render=r"(?<!NOT )DEFERRABLE",
        b_render=r"NOT DEFERRABLE",
        none_forbidden=(r"DEFERRABLE",),
    ),
    PairSite(
        "ForeignKeyConstraint initially_deferred/initially_immediate",
        lambda d, kw: ForeignKeyConstraint(
            d, columns=["a"], foreign_key_table=Table(d, "t2"), foreign_key_columns=["b"], **kw
        ),
        {
            "none": {},
            "a": {"initially_deferred": True},
            "b": {"initially_immediate": True},
            "both": {"initially_deferred": True, "initially_immediate": True},
        },
        a_render=r"INITIALLY DEFERRED",
        b_render=r"INITIALLY IMMEDIATE",
        none_forbidden=(r"INITIALLY",),
    ),
    PairSite(
        "ForeignKeyConstraint enforced/not_enforced",
        lambda d, kw: ForeignKeyConstraint(
            d, columns=["a"], foreign_key_table=Table(d, "t2"), foreign_key_columns=["b"], **kw
        ),
        {
            "none": {}, "a": {"enforced": True}, "b": {"not_enforced": True},
            "both": {"enforced": True, "not_enforced": True},
        },
        a_refuse="constraint ENFORCED",
        b_refuse="constraint NOT ENFORCED",
        none_forbidden=(r"ENFORCED",),
    ),
    PairSite(
        "TableConstraint(check) enforced/not_enforced",
        lambda d, kw: TableConstraint(
            # A CHECK's condition sits in a DDL position, which holds no bind
            # parameters -- the value has to be inlined or the constraint
            # formatter refuses it. Spelling the Parameter with ``inline=True``
            # is the same thing every other caller of a DDL condition writes.
            d, branch=TableCheckConstraint(d, Parameter(d, 1, inline=True)), **kw
        ),
        {
            "none": {}, "a": {"enforced": True}, "b": {"not_enforced": True},
            "both": {"enforced": True, "not_enforced": True},
        },
        a_refuse="constraint ENFORCED",
        b_refuse="constraint NOT ENFORCED",
        none_forbidden=(r"ENFORCED",),
    ),
    # ------------------------------------------------------- core set operation
    # The pair guard models two *mutually exclusive* spellings. A set operation
    # has one required ``op`` word (``union`` / ``union_all`` / ``intersect`` /
    # ``except``), so it is not a pair and does not belong here; the word forms
    # are exercised by the roundtrip matrix and the dialect tests instead.
    # --------------------------------------------- oracle-specific sequences
    PairSite(
        "OracleCreateSequenceStatement cycle/no_cycle",
        lambda d, kw: OracleCreateSequenceStatement(d, Sequence(d, "s"), **kw),
        {"none": {}, "a": {"cycle": True}, "b": {"no_cycle": True}, "both": {"cycle": True, "no_cycle": True}},
        a_render=r"(?<!NO)CYCLE",
        b_render=r"NOCYCLE",
        none_forbidden=(r"(?<!NO)CYCLE", r"NOCYCLE"),
    ),
    PairSite(
        "OracleCreateSequenceStatement order/no_order",
        lambda d, kw: OracleCreateSequenceStatement(d, Sequence(d, "s"), **kw),
        {"none": {}, "a": {"order": True}, "b": {"no_order": True}, "both": {"order": True, "no_order": True}},
        a_render=r"(?<!NO)ORDER",
        b_render=r"NOORDER",
        none_forbidden=(r"(?<!NO)ORDER", r"NOORDER"),
    ),
    PairSite(
        "OracleCreateSequenceStatement cache/no_cache",
        lambda d, kw: OracleCreateSequenceStatement(d, Sequence(d, "s"), **kw),
        {"none": {}, "a": {"cache": 10}, "b": {"no_cache": True}, "both": {"cache": 10, "no_cache": True}},
        a_render=r"(?<!NO)CACHE 10",
        b_render=r"NOCACHE",
        none_forbidden=(r"(?<!NO)CACHE", r"NOCACHE"),
    ),
    # ------------------------------------------------------ oracle type flags
    PairSite(
        "OracleAlterTypeFinalAction final/not_final",
        lambda d, kw: OracleAlterTypeFinalAction(d, **kw),
        {"none": {}, "a": {"final": True}, "b": {"not_final": True}, "both": {"final": True, "not_final": True}},
        mandatory=True,
        a_render=r"(?<!NOT )FINAL",
        b_render=r"NOT FINAL",
        none_forbidden=(r"FINAL",),
    ),
    PairSite(
        "OracleAlterTypeInstantiableAction instantiable/not_instantiable",
        lambda d, kw: OracleAlterTypeInstantiableAction(d, **kw),
        {
            "none": {},
            "a": {"instantiable": True},
            "b": {"not_instantiable": True},
            "both": {"instantiable": True, "not_instantiable": True},
        },
        mandatory=True,
        a_render=r"(?<!NOT )INSTANTIABLE",
        b_render=r"NOT INSTANTIABLE",
        none_forbidden=(r"INSTANTIABLE",),
    ),
    PairSite(
        "OracleObjectTypeDefinition editionable/noneditionable",
        lambda d, kw: CreateTypeStatement(
            d, Type(d, "t"), OracleObjectTypeDefinition(d, attributes=["a NUMBER"], **kw)
        ),
        {
            "none": {},
            "a": {"editionable": True},
            "b": {"noneditionable": True},
            "both": {"editionable": True, "noneditionable": True},
        },
        a_render=r"(?<!NON)EDITIONABLE",
        b_render=r"NONEDITIONABLE",
        none_forbidden=(r"EDITIONABLE",),
    ),
    PairSite(
        "OracleCreateTypeBodyStatement editionable/noneditionable",
        lambda d, kw: OracleCreateTypeBodyStatement(d, Type(d, "t"), "END;", **kw),
        {
            "none": {},
            "a": {"editionable": True},
            "b": {"noneditionable": True},
            "both": {"editionable": True, "noneditionable": True},
        },
        a_render=r"(?<!NON)EDITIONABLE",
        b_render=r"NONEDITIONABLE",
        none_forbidden=(r"EDITIONABLE",),
    ),
    PairSite(
        "OracleVarrayTypeDefinition persistable/not_persistable (already target shape)",
        lambda d, kw: OracleVarrayTypeDefinition(d, element_type="NUMBER", size_limit=10, **kw),
        {
            "none": {}, "a": {"persistable": True}, "b": {"persistable": False},
            "both": {"persistable": True, "not_persistable": True},
        },
        a_render=r"(?<!NOT )PERSISTABLE",
        b_render=r"NOT PERSISTABLE",
        none_forbidden=(r"PERSISTABLE",),
    ),
    # ------------------------------------------------ oracle materialized view
    PairSite(
        "OracleCreateMaterializedViewStatement enable/disable query rewrite",
        lambda d, kw: OracleCreateMaterializedViewStatement(d, MaterializedView(d, "mv"), _query(d), **kw),
        {
            "none": {},
            "a": {"enable_query_rewrite": True},
            "b": {"disable_query_rewrite": True},
            "both": {"enable_query_rewrite": True, "disable_query_rewrite": True},
        },
        a_render=r"ENABLE QUERY REWRITE",
        b_render=r"DISABLE QUERY REWRITE",
        none_forbidden=(r"QUERY REWRITE",),
    ),
    # ------------------------------------------------- oracle ALTER TABLE modes
    PairSite(
        "OracleReadOnlyAction read_only/read_write",
        lambda d, kw: OracleReadOnlyAction(d, **kw),
        {
            "none": {}, "a": {"read_only": True}, "b": {"read_write": True},
            "both": {"read_only": True, "read_write": True},
        },
        mandatory=True,
        a_render=r"READ ONLY",
        b_render=r"READ WRITE",
        none_forbidden=(r"READ ONLY", r"READ WRITE"),
    ),
    PairSite(
        "OracleRowMovementAction enable/disable",
        lambda d, kw: OracleRowMovementAction(d, **kw),
        {"none": {}, "a": {"enable": True}, "b": {"disable": True}, "both": {"enable": True, "disable": True}},
        mandatory=True,
        a_render=r"ENABLE ROW MOVEMENT",
        b_render=r"DISABLE ROW MOVEMENT",
        none_forbidden=(r"ROW MOVEMENT",),
    ),
)


@pytest.mark.parametrize("site", SITES, ids=[site.name for site in SITES])
def test_pair_states_are_pairwise_distinguishable(site: PairSite) -> None:
    dialect = _dialect()
    outcomes = {state: _outcome(site, dialect, state) for state in ("none", "a", "b", "both")}

    # 1. Both sides set is API misuse: ValueError, at construction for clauses
    #    still judged there and at render time for the opt-in validators.
    both = outcomes["both"]
    assert both[0] == site.both_phase, (
        f"{site.name}: both-set must fail at {site.both_phase}, got {both!r}"
    )
    assert both[1] == "ValueError", f"{site.name}: both-set must raise ValueError, got {both!r}"
    assert "mutually exclusive" in both[2], (
        f"{site.name}: both-set message must say 'mutually exclusive', got {both[2]!r}"
    )

    # 2. Neither set: no spelling (optional) or a named refusal (mandatory).
    none = outcomes["none"]
    if site.mandatory:
        assert none[0] == "construct", f"{site.name}: mandatory clause must refuse neither-set, got {none!r}"
        assert none[1] == "ValueError", f"{site.name}: neither-set must raise ValueError, got {none!r}"
        assert "exactly one" in none[2], f"{site.name}: neither-set message must say 'exactly one', got {none[2]!r}"
    else:
        assert none[0] == "render", f"{site.name}: neither-set must render, got {none!r}"
        for pattern in site.none_forbidden:
            assert not re.search(pattern, none[1]), (
                f"{site.name}: neither-set must not emit /{pattern}/, got {none[1]!r}"
            )

    # 3. Each side set: its own spelling, or a named refusal where the dialect
    #    has no spelling for that side.
    _assert_side(site.name, "a", outcomes["a"], site.a_render, site.a_refuse)
    _assert_side(site.name, "b", outcomes["b"], site.b_render, site.b_refuse)

    # 4. Four states pairwise distinguishable.
    assert len(set(outcomes.values())) == 4, (
        f"{site.name}: the four states are not pairwise distinguishable: {outcomes!r}"
    )
