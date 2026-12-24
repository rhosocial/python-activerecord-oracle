# tests/rhosocial/activerecord_oracle_test/feature/backend/explain/test_oracle_explain_usage.py
"""Index-usage classification of PLAN_TABLE rows, offline.

The plan shapes here are the ones Oracle's tuning guide prints: a full scan,
an index range scan under a ``TABLE ACCESS BY INDEX ROWID`` step, an index
fast full scan on its own, a bitmap plan whose conversion and index steps sit
under a lookup, and a join that mixes a full scan with an index access.

Everything is offline.  ``EXPLAIN PLAN`` writes to ``PLAN_TABLE`` and reading
those rows back needs a live server, so the classifier is driven with the row
dictionaries the backend's query returns.  The ``PLAN_TABLE`` round trip
itself is left to CI, which has the Oracle service.
"""

from typing import Any, Dict, List, Optional

import pytest

from rhosocial.activerecord.backend.explain import IndexUsage
from rhosocial.activerecord.backend.impl.oracle.explain import (
    OracleExplainResult,
    OraclePlanAccessKind,
    OraclePlanOperationCatalogue,
)


def plan_row(
    row_id: Optional[int],
    operation: str,
    options: Optional[str] = None,
    object_name: Optional[str] = None,
    parent_id: Optional[int] = None,
    **extra: Any,
) -> Dict[str, Any]:
    """One PLAN_TABLE row with the upper-case keys the query projects."""
    row: Dict[str, Any] = {
        "ID": row_id,
        "PARENT_ID": parent_id,
        "OPERATION": operation,
        "OPTIONS": options,
        "OBJECT_NAME": object_name,
    }
    row.update({key.upper(): value for key, value in extra.items()})
    return row


# --- verbatim plan shapes --------------------------------------------------

FULL_SCAN_PLAN: List[Dict[str, Any]] = [
    plan_row(0, "SELECT STATEMENT"),
    plan_row(1, "TABLE ACCESS", "FULL", "USERS", parent_id=0, cost=12),
]

RANGE_SCAN_WITH_LOOKUP_PLAN: List[Dict[str, Any]] = [
    plan_row(0, "SELECT STATEMENT"),
    plan_row(1, "TABLE ACCESS", "BY INDEX ROWID BATCHED", "ORDERS", parent_id=0),
    plan_row(2, "INDEX", "RANGE SCAN", "IX_ORDERS_DATE", parent_id=1),
]

FAST_FULL_SCAN_PLAN: List[Dict[str, Any]] = [
    plan_row(0, "SELECT STATEMENT"),
    plan_row(1, "INDEX", "FAST FULL SCAN", "IX_USERS_EMAIL", parent_id=0),
]

BITMAP_WITH_LOOKUP_PLAN: List[Dict[str, Any]] = [
    plan_row(0, "SELECT STATEMENT"),
    plan_row(1, "TABLE ACCESS", "BY INDEX ROWID", "ORDERS", parent_id=0),
    plan_row(2, "BITMAP CONVERSION", "TO ROWIDS", parent_id=1),
    plan_row(3, "BITMAP INDEX", "SINGLE VALUE", "IX_ORDERS_STATUS", parent_id=2),
]

JOIN_FULL_SCAN_AND_INDEX_PLAN: List[Dict[str, Any]] = [
    plan_row(0, "SELECT STATEMENT"),
    plan_row(1, "HASH JOIN", parent_id=0),
    plan_row(2, "TABLE ACCESS", "FULL", "USERS", parent_id=1),
    plan_row(3, "INDEX", "FAST FULL SCAN", "IX_ORDERS_DATE", parent_id=1),
]


def build(rows: List[Dict[str, Any]]) -> OracleExplainResult:
    """A result built from PLAN_TABLE-shaped rows, tree included."""
    return OracleExplainResult.from_rows(rows)


# --- plan-level verdicts ---------------------------------------------------


class TestPlanVerdicts:
    """The four-way verdict, applied to the canonical plan shapes."""

    def test_a_full_scan_is_reported_as_one(self) -> None:
        plan = build(FULL_SCAN_PLAN)
        assert plan.analyze_index_usage() is IndexUsage.FULL_SCAN
        assert plan.is_full_scan is True
        assert plan.is_index_used is False
        assert plan.is_covering_index is False
        # The legacy predicate and summary stay on the result.
        assert plan.has_full_scan() is True
        assert plan.get_summary()["full_scans"] == 1

    def test_an_index_range_scan_under_a_rowid_step_is_a_lookup(self) -> None:
        plan = build(RANGE_SCAN_WITH_LOOKUP_PLAN)
        assert plan.analyze_index_usage() is IndexUsage.INDEX_WITH_LOOKUP
        assert plan.is_index_used is True
        assert plan.is_covering_index is False
        assert plan.is_full_scan is False

    def test_the_batched_rowid_step_is_the_same_lookup(self) -> None:
        """``BATCHED`` fetches rowids in batches; it is still a table fetch."""
        plan = build(
            [
                plan_row(0, "SELECT STATEMENT"),
                plan_row(1, "TABLE ACCESS", "BY INDEX ROWID BATCHED", "ORDERS", parent_id=0),
                plan_row(2, "INDEX", "UNIQUE SCAN", "PK_ORDERS", parent_id=1),
            ]
        )
        assert plan.analyze_index_usage() is IndexUsage.INDEX_WITH_LOOKUP
        assert plan.row_index_usage(plan.rows[1]) is IndexUsage.INDEX_WITH_LOOKUP

    def test_an_index_fast_full_scan_alone_is_covering(self) -> None:
        """The index is read as a table, so no rowid step is needed."""
        plan = build(FAST_FULL_SCAN_PLAN)
        assert plan.analyze_index_usage() is IndexUsage.COVERING_INDEX
        assert plan.is_covering_index is True
        assert plan.is_index_used is True
        assert plan.is_full_scan is False

    def test_a_bitmap_plan_with_a_lookup_is_a_lookup(self) -> None:
        plan = build(BITMAP_WITH_LOOKUP_PLAN)
        assert plan.analyze_index_usage() is IndexUsage.INDEX_WITH_LOOKUP
        # The conversion and the bitmap index sit under the rowid step, so
        # they inherit the lookup rather than claiming coverage.
        assert plan.row_index_usage(plan.rows[2]) is IndexUsage.INDEX_WITH_LOOKUP
        assert plan.row_index_usage(plan.rows[3]) is IndexUsage.INDEX_WITH_LOOKUP

    def test_a_join_mixing_a_full_scan_and_an_index_uses_the_full_scan(self) -> None:
        plan = build(JOIN_FULL_SCAN_AND_INDEX_PLAN)
        assert plan.analyze_index_usage() is IndexUsage.FULL_SCAN
        assert plan.is_full_scan is True
        assert plan.is_covering_index is False
        # The covering side is still visible row by row.
        assert plan.row_index_usage(plan.rows[3]) is IndexUsage.COVERING_INDEX

    def test_an_empty_plan_is_unknown(self) -> None:
        plan = build([])
        assert plan.analyze_index_usage() is IndexUsage.UNKNOWN
        assert plan.is_full_scan is False
        assert plan.is_index_used is False
        assert plan.is_covering_index is False
        assert plan.root is None


# --- row-level classification ---------------------------------------------


class TestRowClassification:
    """One row at a time, ancestry included."""

    def test_a_structural_row_is_unknown(self) -> None:
        plan = build(FULL_SCAN_PLAN)
        assert plan.row_access_kind(plan.rows[0]) is OraclePlanAccessKind.STRUCTURAL
        assert plan.row_index_usage(plan.rows[0]) is IndexUsage.UNKNOWN

    def test_an_index_scan_with_no_rowid_ancestor_is_covering(self) -> None:
        plan = build(FAST_FULL_SCAN_PLAN)
        assert plan.row_access_kind(plan.rows[1]) is OraclePlanAccessKind.INDEX_ACCESS
        assert plan.row_index_usage(plan.rows[1]) is IndexUsage.COVERING_INDEX

    def test_a_unique_scan_with_no_rowid_ancestor_is_covering(self) -> None:
        plan = build(
            [
                plan_row(0, "SELECT STATEMENT"),
                plan_row(1, "INDEX", "UNIQUE SCAN", "PK_USERS", parent_id=0),
            ]
        )
        assert plan.analyze_index_usage() is IndexUsage.COVERING_INDEX

    def test_a_lookup_for_one_object_defeats_covering_for_another(self) -> None:
        """Never claim coverage while a lookup row exists anywhere in the plan."""
        plan = build(
            [
                plan_row(0, "SELECT STATEMENT"),
                plan_row(1, "HASH JOIN", parent_id=0),
                plan_row(2, "INDEX", "RANGE SCAN", "IX_USERS_NAME", parent_id=1),
                plan_row(3, "TABLE ACCESS", "BY INDEX ROWID", "ORDERS", parent_id=1),
                plan_row(4, "INDEX", "UNIQUE SCAN", "PK_ORDERS", parent_id=3),
            ]
        )
        assert plan.row_index_usage(plan.rows[2]) is IndexUsage.COVERING_INDEX
        assert plan.analyze_index_usage() is IndexUsage.INDEX_WITH_LOOKUP

    def test_an_unclassified_table_access_blocks_a_covering_claim(self) -> None:
        """``BY USER ROWID`` reads a row without an index the plan can see."""
        plan = build(
            [
                plan_row(0, "SELECT STATEMENT"),
                plan_row(1, "TABLE ACCESS", "BY USER ROWID", "USERS", parent_id=0),
                plan_row(2, "INDEX", "RANGE SCAN", "IX_ORDERS_DATE", parent_id=0),
            ]
        )
        assert (
            plan.row_access_kind(plan.rows[1])
            is OraclePlanAccessKind.UNCLASSIFIED_TABLE_ACCESS
        )
        assert plan.analyze_index_usage() is IndexUsage.UNKNOWN

    def test_an_unknown_index_option_is_not_guessed_at(self) -> None:
        """An ``INDEX`` row whose option is not a scan is not an index access."""
        plan = build(
            [
                plan_row(0, "SELECT STATEMENT"),
                plan_row(1, "INDEX", None, "IX_SOMETHING", parent_id=0),
            ]
        )
        assert plan.row_access_kind(plan.rows[1]) is OraclePlanAccessKind.STRUCTURAL
        assert plan.analyze_index_usage() is IndexUsage.UNKNOWN

    def test_a_bitmap_index_is_an_index_access_whatever_its_option(self) -> None:
        plan = build(
            [
                plan_row(0, "SELECT STATEMENT"),
                plan_row(1, "BITMAP INDEX", "KEY ITERATION", "IX_USERS_STATUS", parent_id=0),
            ]
        )
        assert plan.row_access_kind(plan.rows[1]) is OraclePlanAccessKind.INDEX_ACCESS
        assert plan.analyze_index_usage() is IndexUsage.COVERING_INDEX

    def test_a_bitmap_conversion_from_rowids_is_not_an_index_access(self) -> None:
        plan = build(
            [
                plan_row(0, "SELECT STATEMENT"),
                plan_row(1, "BITMAP CONVERSION", "FROM ROWIDS", parent_id=0),
            ]
        )
        assert plan.row_access_kind(plan.rows[1]) is OraclePlanAccessKind.STRUCTURAL
        assert plan.analyze_index_usage() is IndexUsage.UNKNOWN

    def test_operation_text_is_normalised_before_matching(self) -> None:
        """Lower case and padded spellings name the same operation."""
        plan = build(
            [
                plan_row(0, " select statement "),
                plan_row(1, " table access ", " full ", "users", parent_id=0),
            ]
        )
        assert plan.row_index_usage(plan.rows[1]) is IndexUsage.FULL_SCAN

    def test_the_catalogue_matches_exact_spellings_only(self) -> None:
        """``TABLE ACCESS BY INDEX ROWID`` is not the ``INDEX`` operation."""
        assert OraclePlanOperationCatalogue.is_index_lookup(
            "TABLE ACCESS", "by index rowid batched"
        )
        assert not OraclePlanOperationCatalogue.is_index_access("TABLE ACCESS", "BY INDEX ROWID")
        assert not OraclePlanOperationCatalogue.is_index_access("INDEX", "RANGE SCAN EXTRA")

    def test_an_orphan_rows_parent_is_not_invented(self) -> None:
        """A parent id with no row stops the ancestor walk."""
        plan = build([plan_row(1, "INDEX", "RANGE SCAN", "IX_X", parent_id=9)])
        assert plan.ancestor_rows(plan.rows[0]) == []
        assert plan.analyze_index_usage() is IndexUsage.COVERING_INDEX


# --- summary + row model ---------------------------------------------------


class TestSummaryAndRowModel:
    """The counters, the tolerant cell types and the projected columns."""

    def test_the_summary_counts_rows_by_access_kind(self) -> None:
        plan = build(BITMAP_WITH_LOOKUP_PLAN)
        summary = plan.access_summary()
        # The rowid step, the conversion and the bitmap index all report the
        # same lookup; the counters drive the verdict, they do not count
        # distinct relation accesses.
        assert summary.index_lookup_rows == 3
        assert summary.full_scan_rows == 0
        assert summary.index_access_rows == 0
        assert summary.unclassified_table_access_rows == 0
        assert summary.verdict is IndexUsage.INDEX_WITH_LOOKUP

    def test_the_summary_counts_a_covering_plan_as_index_access_only(self) -> None:
        summary = build(FAST_FULL_SCAN_PLAN).access_summary()
        assert summary.index_access_rows == 1
        assert summary.index_lookup_rows == 0
        assert summary.full_scan_rows == 0

    def test_numeric_cells_accept_oracles_decimal_text(self) -> None:
        """COST/CARDINALITY/BYTES are tolerated as int, float or text."""
        plan = build(
            [
                plan_row(0, "SELECT STATEMENT", cost="1"),
                plan_row(1, "TABLE ACCESS", "FULL", "USERS", parent_id=0, cost="10.5"),
            ]
        )
        assert plan.get_total_cost() == pytest.approx(11.5)
        assert plan.rows[1].cost == "10.5"
        assert plan.rows[1].as_number("not a number") is None

    def test_an_empty_string_cost_does_not_break_the_total(self) -> None:
        plan = build([plan_row(0, "SELECT STATEMENT", cost="")])
        assert plan.get_total_cost() == 0.0

    def test_position_and_projection_are_modelled(self) -> None:
        """The query projects POSITION and PROJECTION; the model keeps them."""
        plan = build(
            [
                plan_row(0, "SELECT STATEMENT"),
                plan_row(
                    1,
                    "TABLE ACCESS",
                    "BY INDEX ROWID",
                    "USERS",
                    parent_id=0,
                    position=1,
                    projection='"ID", "NAME"',
                ),
            ]
        )
        row = plan.rows[1]
        assert row.position == 1
        assert row.projection == '"ID", "NAME"'

    def test_predicates_are_exposed_separately_and_together(self) -> None:
        plan = build(
            [
                plan_row(
                    1,
                    "TABLE ACCESS",
                    "FULL",
                    "USERS",
                    access_predicates='"STATUS" = \'A\'',
                    filter_predicates='"NAME" LIKE \'A%\'',
                )
            ]
        )
        row = plan.rows[0]
        assert row.access_predicates == '"STATUS" = \'A\''
        assert row.filter_predicates == '"NAME" LIKE \'A%\''
        assert row.predicate_info == row.access_predicates

    def test_raw_rows_keep_the_dictionary_shaped_cells(self) -> None:
        """The typed model is a projection; the raw cells remain available."""
        result = OracleExplainResult.from_raw_rows(
            raw_rows=[plan_row(0, "SELECT STATEMENT", other_xml="<x/>")],
            sql="EXPLAIN PLAN FOR SELECT 1 FROM DUAL",
            duration=0.01,
        )
        assert result.raw_rows[0]["OTHER_XML"] == "<x/>"
        assert result.raw_rows[0]["OTHER_XML"] not in result.rows[0].to_dict().values()

    def test_from_raw_rows_reads_the_backends_lower_case_keys(self) -> None:
        """The backend lower-cases dictionary names before the row arrives."""
        result = OracleExplainResult.from_raw_rows(
            raw_rows=[
                {"id": 0, "parent_id": None, "operation": "SELECT STATEMENT"},
                {"id": 1, "parent_id": 0, "operation": "TABLE ACCESS", "options": "FULL"},
            ],
            sql="EXPLAIN PLAN FOR SELECT 1 FROM DUAL",
            duration=0.1,
        )
        assert result.rows[1].operation == "TABLE ACCESS"
        assert result.root is not None and result.root.id == 0
        assert result.sql.startswith("EXPLAIN PLAN FOR")
        assert result.duration == pytest.approx(0.1)

    def test_the_tree_is_built_from_parent_ids(self) -> None:
        plan = build(RANGE_SCAN_WITH_LOOKUP_PLAN)
        assert plan.root is not None and plan.root.id == 0
        assert [child.id for child in plan.root.children] == [1]
        assert [child.id for child in plan.rows[1].children] == [2]

    def test_a_cycle_does_not_loop_forever(self) -> None:
        rows = [
            dict(plan_row(1, "INDEX", "RANGE SCAN", "IX_X"), PARENT_ID=2),
            dict(plan_row(2, "TABLE ACCESS", "BY INDEX ROWID", "USERS"), PARENT_ID=1),
        ]
        plan = build(rows)
        assert [row.id for row in plan.ancestor_rows(plan.rows[0])] == [2]
