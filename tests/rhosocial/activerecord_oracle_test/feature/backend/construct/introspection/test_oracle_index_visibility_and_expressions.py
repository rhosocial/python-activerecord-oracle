# tests/rhosocial/activerecord_oracle_test/feature/backend/construct/introspection/test_oracle_index_visibility_and_expressions.py  # noqa: E501
"""The index facts Oracle's catalogue carries and the neutral type now holds.

Three facts used to stop at the data dictionary: an ``INVISIBLE`` index was
reported like a visible one, a function-based key lost its expression text
(``ALL_IND_COLUMNS`` names it ``SYS_NC...$``), and an index on an
index-organized table was indistinguishable from one on a heap table.

Everything here is offline: the ``index_info_statement`` is rendered and its
shape inspected, and ``parse_indexes`` is driven with synthetic dictionary
rows.  The query's first execution against a real catalogue belongs to CI.
"""

from types import SimpleNamespace
from typing import Any, Dict, List, Optional, Tuple

from rhosocial.activerecord.backend.impl.oracle.dialect import OracleDialect
from rhosocial.activerecord.backend.impl.oracle.introspection.introspector import (
    OracleIntrospector,
)
from rhosocial.activerecord.backend.introspection.types import IndexType


class StubBackend:
    """The backend surface the introspector mixin reads."""

    def __init__(self) -> None:
        self.config = SimpleNamespace(username="ar_crm")
        self._version = (23, 0, 0)
        self.dialect = OracleDialect(version=self._version)

    def get_cached_server_version(self) -> Optional[Tuple[int, ...]]:
        """The I/O-free version the introspector status surface reads."""
        return self._version


class Recorder:
    """Accepts statements and returns nothing; only rendering is exercised."""

    def execute(self, sql: str, params: Tuple = ()) -> List[Dict[str, Any]]:
        return []


def make_inspector() -> OracleIntrospector:
    return OracleIntrospector(StubBackend(), Recorder())


def squash(sql: str) -> str:
    """Lower-case, whitespace-free, quote-free SQL for shape assertions."""
    return "".join(sql.lower().split()).replace('"', "")


def index_row(
    name: str,
    index_type: str = "NORMAL",
    uniqueness: str = "NONUNIQUE",
    column_name: str = "ID",
    column_position: int = 1,
    visibility: Optional[str] = "VISIBLE",
    column_expression: Optional[str] = None,
    iot_type: Optional[str] = None,
    constraint_type: Optional[str] = None,
    descend: str = "ASC",
) -> Dict[str, Any]:
    """One ``ALL_INDEXES``/``ALL_IND_COLUMNS`` row in dictionary shape."""
    return {
        "INDEX_NAME": name,
        "INDEX_TYPE": index_type,
        "UNIQUENESS": uniqueness,
        "CONSTRAINT_TYPE": constraint_type,
        "COLUMN_NAME": column_name,
        "COLUMN_POSITION": column_position,
        "DESCEND": descend,
        "VISIBILITY": visibility,
        "IOT_TYPE": iot_type,
        "COLUMN_EXPRESSION": column_expression,
    }


class TestVisibility:
    """``VISIBILITY`` decides ``IndexInfo.is_visible``."""

    def test_a_visible_index_is_visible(self) -> None:
        inspector = make_inspector()
        (index,) = inspector.parse_indexes([index_row("IX_ID")], "CUSTOMERS", "AR_CRM")
        assert index.is_visible is True

    def test_an_invisible_index_is_not(self) -> None:
        inspector = make_inspector()
        (index,) = inspector.parse_indexes(
            [index_row("IX_HIDDEN", visibility="INVISIBLE")], "CUSTOMERS", "AR_CRM"
        )
        assert index.is_visible is False

    def test_a_row_without_the_column_keeps_the_core_default(self) -> None:
        """An older dictionary read that did not project VISIBILITY."""
        inspector = make_inspector()
        row = index_row("IX_ID")
        del row["VISIBILITY"]
        (index,) = inspector.parse_indexes([row], "CUSTOMERS", "AR_CRM")
        assert index.is_visible is True


class TestKeyExpressions:
    """``ALL_IND_EXPRESSIONS.COLUMN_EXPRESSION`` lands on the column entry."""

    def test_a_function_based_key_carries_its_expression(self) -> None:
        inspector = make_inspector()
        (index,) = inspector.parse_indexes(
            [
                index_row(
                    "IX_UPPER_NAME",
                    index_type="FUNCTION-BASED NORMAL",
                    column_name="SYS_NC00005$",
                    column_expression='UPPER("NAME")',
                )
            ],
            "CUSTOMERS",
            "AR_CRM",
        )
        assert index.columns[0].expression == 'UPPER("NAME")'
        assert index.columns[0].name == "SYS_NC00005$"
        assert index.extra["function_based"] is True
        # A function-based B-tree is still a B-tree.
        assert index.index_type is IndexType.BTREE

    def test_a_plain_key_has_no_expression(self) -> None:
        inspector = make_inspector()
        (index,) = inspector.parse_indexes([index_row("IX_ID")], "CUSTOMERS", "AR_CRM")
        assert index.columns[0].expression is None

    def test_only_the_expression_key_is_marked(self) -> None:
        """One row per column position; the expression rides on its own row."""
        inspector = make_inspector()
        (index,) = inspector.parse_indexes(
            [
                index_row("IX_MIXED", index_type="FUNCTION-BASED NORMAL"),
                index_row(
                    "IX_MIXED",
                    index_type="FUNCTION-BASED NORMAL",
                    column_name="SYS_NC00006$",
                    column_position=2,
                    column_expression='LOWER("EMAIL")',
                ),
            ],
            "CUSTOMERS",
            "AR_CRM",
        )
        assert [column.name for column in index.columns] == ["ID", "SYS_NC00006$"]
        assert index.columns[0].expression is None
        assert index.columns[1].expression == 'LOWER("EMAIL")'


class TestIndexTypeMapping:
    """What the core enum can hold, and what stays in ``extra``."""

    def test_a_bitmap_index_keeps_its_flag_and_core_unknown(self) -> None:
        """Core has no bitmap member, so UNKNOWN is the honest member."""
        inspector = make_inspector()
        (index,) = inspector.parse_indexes(
            [index_row("IX_BITMAP", index_type="BITMAP")], "CUSTOMERS", "AR_CRM"
        )
        assert index.extra["bitmap"] is True
        assert index.extra["oracle_index_type"] == "BITMAP"
        assert index.index_type is IndexType.UNKNOWN

    def test_a_function_based_bitmap_reports_both_flags(self) -> None:
        inspector = make_inspector()
        (index,) = inspector.parse_indexes(
            [
                index_row(
                    "IX_FB_BITMAP",
                    index_type="FUNCTION-BASED BITMAP",
                    column_expression='UPPER("NAME")',
                )
            ],
            "CUSTOMERS",
            "AR_CRM",
        )
        assert index.extra["bitmap"] is True
        assert index.extra["function_based"] is True
        assert index.index_type is IndexType.UNKNOWN

    def test_a_reverse_key_index_is_a_btree(self) -> None:
        inspector = make_inspector()
        (index,) = inspector.parse_indexes(
            [index_row("IX_REV", index_type="NORMAL/REV")], "CUSTOMERS", "AR_CRM"
        )
        assert index.index_type is IndexType.BTREE

    def test_a_domain_index_is_not_guessed_at(self) -> None:
        inspector = make_inspector()
        (index,) = inspector.parse_indexes(
            [index_row("IX_DOMAIN", index_type="DOMAIN")], "CUSTOMERS", "AR_CRM"
        )
        assert index.index_type is IndexType.UNKNOWN
        assert index.extra["oracle_index_type"] == "DOMAIN"


class TestIndexOrganizedTables:
    """``extra["iot"]`` names an index on an index-organized table."""

    def test_the_tables_iot_type_marks_the_index(self) -> None:
        inspector = make_inspector()
        (index,) = inspector.parse_indexes(
            [index_row("IX_ID", iot_type="IOT")], "CUSTOMERS", "AR_CRM"
        )
        assert index.extra["iot"] is True

    def test_the_top_index_type_alone_marks_it(self) -> None:
        """``IOT - TOP`` is the IOT's own index even if the join found no table."""
        inspector = make_inspector()
        (index,) = inspector.parse_indexes(
            [index_row("PK_CUSTOMERS", index_type="IOT - TOP")], "CUSTOMERS", "AR_CRM"
        )
        assert index.extra["iot"] is True
        assert index.index_type is IndexType.BTREE

    def test_a_secondary_iot_index_is_marked_through_the_table(self) -> None:
        """A secondary index on an IOT is NORMAL, but its table is an IOT."""
        inspector = make_inspector()
        (index,) = inspector.parse_indexes(
            [index_row("IX_NAME", iot_type="IOT")], "CUSTOMERS", "AR_CRM"
        )
        assert index.index_type is IndexType.BTREE
        assert index.extra["iot"] is True

    def test_a_heap_table_index_is_not_marked(self) -> None:
        inspector = make_inspector()
        (index,) = inspector.parse_indexes(
            [index_row("IX_ID", iot_type=None)], "CUSTOMERS", "AR_CRM"
        )
        assert "iot" not in index.extra


class TestIndexQueryShape:
    """The statement asks for the new facts without changing its bindings."""

    def test_the_statement_joins_the_expression_and_table_views(self) -> None:
        inspector = make_inspector()
        sql, params = inspector.index_info_statement(
            table_name="customers", schema="ar_crm"
        ).to_sql()
        squashed = squash(sql)
        assert "all_indexes" in squashed
        assert "all_ind_columns" in squashed
        assert "all_ind_expressions" in squashed
        assert "all_tables" in squashed
        assert "column_expression" in squashed
        assert "visibility" in squashed
        assert "iot_type" in squashed
        # The table and owner are bound, never inlined.
        assert params == ("AR_CRM", "CUSTOMERS")

    def test_the_existing_primary_key_join_is_unchanged(self) -> None:
        inspector = make_inspector()
        sql, _ = inspector.index_info_statement(
            table_name="customers", schema="ar_crm"
        ).to_sql()
        squashed = squash(sql)
        assert "all_constraints" in squashed
        assert "leftjoin" in squashed
        assert "'p'" in squashed
        assert "constraint_type" in squashed
