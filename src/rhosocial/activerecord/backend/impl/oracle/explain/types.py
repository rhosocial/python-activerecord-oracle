# src/rhosocial/activerecord/backend/impl/oracle/explain/types.py
"""Oracle EXPLAIN PLAN result types.

``EXPLAIN PLAN [SET STATEMENT_ID ...] FOR <statement>`` writes its answer to
``PLAN_TABLE`` and returns no client result set.  The backend reads those rows
back and hands them here, so this module models one PLAN_TABLE row, the plan
those rows form, and the index-usage verdict derived from the plan.

Classification is textual but never free-text guessing: a row's access kind is
decided by exact matches against the OPERATION/OPTIONS vocabulary recorded in
:class:`OraclePlanOperationCatalogue`, after normalising (trimming and
upper-casing) the two strings.  Nothing is inferred from substrings, column
names or the plan text as a whole.

Index usage is a per-plan verdict with a fixed precedence (see
:meth:`OraclePlanAccessSummary.verdict`):

1. any ``TABLE ACCESS`` with the ``FULL`` option -> ``FULL_SCAN``;
2. else any ``TABLE ACCESS BY INDEX ROWID`` (``BATCHED`` included), or any
   index access beneath one -> ``INDEX_WITH_LOOKUP``;
3. else a table access the plan does not let us classify (``BY USER ROWID``,
   ``SAMPLE``) -> ``UNKNOWN``; the plan cannot prove the covering claim;
4. else an index access with no ``TABLE ACCESS BY INDEX ROWID`` ancestor
   (``INDEX RANGE/UNIQUE/FULL/FAST FULL/SKIP SCAN``, ``BITMAP INDEX``,
   ``BITMAP CONVERSION TO ROWIDS``) -> ``COVERING_INDEX``.  ``INDEX FAST FULL
   SCAN`` alone counts: it reads the index as if it were a table;
5. else (no relation access at all, including an empty plan) -> ``UNKNOWN``.

An index-organized table keeps its rows inside the index, so an index scan on
an IOT with no lookup row is covering by construction.  A secondary index on an
IOT stores the primary key (a logical rowid), and fetching a row through it
still shows a ``TABLE ACCESS BY INDEX ROWID`` step, which rule 2 reports as a
lookup.
"""

from enum import Enum
from typing import Any, ClassVar, Dict, List, Optional, Sequence, Union

from pydantic import BaseModel, ConfigDict, Field

from rhosocial.activerecord.backend.explain.types import BaseExplainResult
from rhosocial.activerecord.backend.explain.usage import IndexUsage

#: A tolerant PLAN_TABLE numeric cell.  Oracle reports COST as NUMBER,
#: CARDINALITY and BYTES as NUMBER, but an older plan table or a driver-side
#: conversion can hand back the decimal as text; all three are accepted rather
#: than letting one spelling fail validation.
PlanTableNumber = Union[int, float, str]


class OraclePlanAccessKind(str, Enum):
    """The relation access one PLAN_TABLE row contributes.

    This is an access *kind*, not a spelling: every alias Oracle has for a
    full scan or an index scan maps onto one of these members through
    :class:`OraclePlanOperationCatalogue`.
    """

    FULL_SCAN = "full_scan"
    INDEX_LOOKUP = "index_lookup"
    INDEX_ACCESS = "index_access"
    UNCLASSIFIED_TABLE_ACCESS = "unclassified_table_access"
    STRUCTURAL = "structural"


class OraclePlanOperationCatalogue:
    """Oracle's PLAN_TABLE OPERATION/OPTIONS vocabulary and what it means.

    Every set here is exact text, compared after :meth:`normalized`.  A
    spelling absent from the sets is not guessed at -- it falls through to
    ``UNCLASSIFIED_TABLE_ACCESS`` or ``STRUCTURAL``, which keeps a plan from
    claiming coverage it did not prove.
    """

    #: Operations that read a relation's rows (a table, or a materialized view).
    TABLE_ACCESS = "TABLE ACCESS"
    MAT_VIEW_ACCESS = "MAT_VIEW ACCESS"
    MAT_VIEW_REWRITE_ACCESS = "MAT_VIEW REWRITE ACCESS"

    #: Operations that read an index.
    INDEX = "INDEX"
    BITMAP_INDEX = "BITMAP INDEX"
    BITMAP_CONVERSION = "BITMAP CONVERSION"

    TABLE_ACCESS_OPERATIONS = frozenset({TABLE_ACCESS, MAT_VIEW_ACCESS, MAT_VIEW_REWRITE_ACCESS})

    #: ``TABLE ACCESS`` options that read the whole relation with no index.
    FULL_SCAN_OPTIONS = frozenset({"FULL"})

    #: ``TABLE ACCESS`` options that fetch a row by a rowid an index produced.
    #: ``BATCHED`` is the same step with rowids fetched in batches; a global
    #: index's rowid and its batched variant behave identically here.
    LOOKUP_OPTIONS = frozenset(
        {
            "BY INDEX ROWID",
            "BY INDEX ROWID BATCHED",
            "BY GLOBAL INDEX ROWID",
            "BY GLOBAL INDEX ROWID BATCHED",
        }
    )

    #: ``INDEX`` scan options.  A plain ``INDEX`` row whose option is not one of
    #: these is not classified, because the option is what says rows came out
    #: of it rather than, say, a create step.
    INDEX_SCAN_OPTIONS = frozenset(
        {
            "RANGE SCAN",
            "RANGE SCAN DESCENDING",
            "RANGE SCAN (MIN/MAX)",
            "UNIQUE SCAN",
            "FULL SCAN",
            "FULL SCAN DESCENDING",
            "FULL SCAN (MIN/MAX)",
            "FAST FULL SCAN",
            "FAST FULL SCAN DESCENDING",
            "SKIP SCAN",
            "DOMAIN INDEX",
        }
    )

    #: ``BITMAP CONVERSION`` option that turns an index into rowids.  The
    #: reverse direction (``FROM ROWIDS``) is not an index read.
    ROWID_CONVERSION_OPTIONS = frozenset({"TO ROWIDS"})

    @staticmethod
    def normalized(text: Optional[str]) -> str:
        """Trim and upper-case one OPERATION/OPTIONS cell for comparison."""
        return (text or "").strip().upper()

    @classmethod
    def is_table_access(cls, operation: Optional[str], options: Optional[str] = None) -> bool:
        """Whether *operation* reads a relation's rows."""
        return cls.normalized(operation) in cls.TABLE_ACCESS_OPERATIONS

    @classmethod
    def is_full_scan(cls, operation: Optional[str], options: Optional[str]) -> bool:
        """Whether the row is a full scan of its relation."""
        return cls.is_table_access(operation) and cls.normalized(options) in cls.FULL_SCAN_OPTIONS

    @classmethod
    def is_index_lookup(cls, operation: Optional[str], options: Optional[str]) -> bool:
        """Whether the row fetches a relation row through an index rowid."""
        return cls.is_table_access(operation) and cls.normalized(options) in cls.LOOKUP_OPTIONS

    @classmethod
    def is_index_access(cls, operation: Optional[str], options: Optional[str]) -> bool:
        """Whether the row reads an index (a scan or a bitmap conversion)."""
        normalized_operation = cls.normalized(operation)
        normalized_options = cls.normalized(options)
        if normalized_operation == cls.INDEX:
            return normalized_options in cls.INDEX_SCAN_OPTIONS
        if normalized_operation == cls.BITMAP_INDEX:
            # A bitmap index is an index read whatever its scan option says.
            return True
        if normalized_operation == cls.BITMAP_CONVERSION:
            return normalized_options in cls.ROWID_CONVERSION_OPTIONS
        return False


class OracleExplainRow(BaseModel):
    """One PLAN_TABLE row, as the columns the backend actually selects.

    The model is deliberately tolerant: ids and depths are optional integers,
    text is optional, and the three estimated numbers accept an integer, a
    float or Oracle's decimal-as-text spelling.  Row facts the backend does
    not request (``OTHER_XML``, ``OBJECT_OWNER``, ...) stay in ``raw_rows``
    on the result rather than in this model.

    ``children`` is filled by :meth:`OracleExplainResult.create_tree`; it is
    never read from ``PLAN_TABLE`` (the parent/child relation is ``ID`` /
    ``PARENT_ID``).
    """

    model_config = ConfigDict(populate_by_name=True)

    # --- columns projected by PLAN_TABLE_QUERY -------------------------
    id: Optional[int] = None
    parent_id: Optional[int] = None
    depth: Optional[int] = None
    position: Optional[int] = None
    operation: Optional[str] = None
    options: Optional[str] = None
    object_name: Optional[str] = None
    object_type: Optional[str] = None
    cost: Optional[PlanTableNumber] = None
    cardinality: Optional[PlanTableNumber] = None
    bytes: Optional[PlanTableNumber] = None
    access_predicates: Optional[str] = None
    filter_predicates: Optional[str] = None
    projection: Optional[str] = None

    # --- PLAN_TABLE facts retained for callers that already read them ---
    # These were modelled before the projection was narrowed; keeping them
    # lets a caller that creates a row from a wider read (or from the CLI) keep
    # working, and ``from_raw_rows`` fills the ones the query returns.
    object_owner: Optional[str] = None
    optimizer: Optional[str] = None
    time: Optional[str] = None
    partition_start: Optional[str] = None
    partition_stop: Optional[str] = None
    partition_id: Optional[int] = None
    predicate_info: Optional[str] = None
    other: Optional[str] = None
    other_tag: Optional[str] = None

    children: List["OracleExplainRow"] = Field(default_factory=list)

    # ------------------------------------------------------------------
    # PLAN_TABLE column mapping
    # ------------------------------------------------------------------

    #: Field name -> PLAN_TABLE column name, for the columns the query selects.
    PLAN_TABLE_COLUMNS: ClassVar[Dict[str, str]] = {
        "id": "ID",
        "parent_id": "PARENT_ID",
        "depth": "DEPTH",
        "position": "POSITION",
        "operation": "OPERATION",
        "options": "OPTIONS",
        "object_name": "OBJECT_NAME",
        "object_type": "OBJECT_TYPE",
        "cost": "COST",
        "cardinality": "CARDINALITY",
        "bytes": "BYTES",
        "access_predicates": "ACCESS_PREDICATES",
        "filter_predicates": "FILTER_PREDICATES",
        "projection": "PROJECTION",
        "object_owner": "OBJECT_OWNER",
        "optimizer": "OPTIMIZER",
        "time": "TIME",
        "partition_start": "PARTITION_START",
        "partition_stop": "PARTITION_STOP",
        "partition_id": "PARTITION_ID",
        "other": "OTHER",
        "other_tag": "OTHER_TAG",
    }

    @staticmethod
    def plan_table_value(row: Dict[str, Any], column: str) -> Any:
        """The value of *column* in *row*, accepting either dictionary spelling.

        The query projects dictionary names in upper case; the backend's
        result mapping lower-cases them before the row reaches this module.
        Both spellings are read explicitly rather than assumed, because both
        are real shapes the caller can hand us.
        """
        if column in row:
            return row[column]
        return row.get(column.lower())

    @classmethod
    def from_plan_table_row(cls, row: Dict[str, Any]) -> "OracleExplainRow":
        """Create one row model from a PLAN_TABLE-shaped mapping."""
        values = {
            field: cls.plan_table_value(row, column)
            for field, column in cls.PLAN_TABLE_COLUMNS.items()
        }
        values["predicate_info"] = values.get("access_predicates") or values.get("filter_predicates")
        return cls(**values)

    # ------------------------------------------------------------------
    # Row-level facts
    # ------------------------------------------------------------------

    def is_full_scan(self) -> bool:
        """Whether this row is a full scan of its relation."""
        return OraclePlanOperationCatalogue.is_full_scan(self.operation, self.options)

    def is_index_lookup(self) -> bool:
        """Whether this row fetches a relation row through an index rowid."""
        return OraclePlanOperationCatalogue.is_index_lookup(self.operation, self.options)

    def is_index_access(self) -> bool:
        """Whether this row reads an index (without asking about its parent)."""
        return OraclePlanOperationCatalogue.is_index_access(self.operation, self.options)

    def is_index_scan(self) -> bool:
        """Whether this operation is reported as an index access (legacy view).

        Kept for callers that already read it; :meth:`is_index_access` is the
        classification the plan-level verdict uses.
        """
        return (
            OraclePlanOperationCatalogue.normalized(self.operation)
            in (
                OraclePlanOperationCatalogue.INDEX,
                OraclePlanOperationCatalogue.BITMAP_INDEX,
                OraclePlanOperationCatalogue.BITMAP_CONVERSION,
            )
            or (
                OraclePlanOperationCatalogue.is_table_access(self.operation)
                and OraclePlanOperationCatalogue.normalized(self.options)
                in ("BY INDEX ROWID", "BY USER ROWID")
            )
        )

    def is_join(self) -> bool:
        """Whether this row is a join operation."""
        normalized = OraclePlanOperationCatalogue.normalized(self.operation)
        return any(
            normalized == name
            or normalized.startswith(name + " ")
            for name in (
                "NESTED LOOPS",
                "HASH JOIN",
                "MERGE JOIN",
                "JOIN FILTER",
                "SEMI JOIN",
                "ANTI JOIN",
            )
        )

    @staticmethod
    def as_number(value: Optional[PlanTableNumber]) -> Optional[float]:
        """A numeric PLAN_TABLE cell as a float, or ``None`` when it is not one."""
        if value is None or isinstance(value, bool):
            return None
        if isinstance(value, (int, float)):
            return float(value)
        try:
            return float(value)
        except (TypeError, ValueError):
            return None

    def get_total_cost(self) -> float:
        """This row's cost plus every descendant's."""
        total = self.as_number(self.cost) or 0.0
        for child in self.children:
            total += child.get_total_cost()
        return total

    def find_operations(self, operation_type: str) -> List["OracleExplainRow"]:
        """Every row in this subtree whose OPERATION is *operation_type*."""
        results = []
        if OraclePlanOperationCatalogue.normalized(self.operation) == (
            OraclePlanOperationCatalogue.normalized(operation_type)
        ):
            results.append(self)
        for child in self.children:
            results.extend(child.find_operations(operation_type))
        return results

    def find_table_accesses(self, table_name: str) -> List["OracleExplainRow"]:
        """Every table access in this subtree whose OBJECT_NAME is *table_name*."""
        results = []
        if (
            OraclePlanOperationCatalogue.is_table_access(self.operation)
            and self.object_name
            and self.object_name.upper() == table_name.upper()
        ):
            results.append(self)
        for child in self.children:
            results.extend(child.find_table_accesses(table_name))
        return results

    def to_dict(self) -> Dict[str, Any]:
        """A dictionary representation, children included."""
        return {
            "id": self.id,
            "parent_id": self.parent_id,
            "depth": self.depth,
            "position": self.position,
            "operation": self.operation,
            "options": self.options,
            "object_name": self.object_name,
            "object_type": self.object_type,
            "cost": self.cost,
            "cardinality": self.cardinality,
            "bytes": self.bytes,
            "access_predicates": self.access_predicates,
            "filter_predicates": self.filter_predicates,
            "projection": self.projection,
            "children": [child.to_dict() for child in self.children],
        }


class OraclePlanAccessSummary(BaseModel):
    """The row counts of one plan, by access kind, and the verdict they yield.

    A row is counted under exactly one kind -- including the index scan that
    sits beneath a ``TABLE ACCESS BY INDEX ROWID``: it inherits that lookup
    from its ancestor, so both rows report the same access.  The counters
    exist to drive the verdict, not to count distinct relation accesses.

    The precedence mirrors the one the other backends use (a full scan
    dominates a join's covering side; any lookup defeats a plan-wide covering
    claim; a relation access the plan does not classify blocks that claim as
    well).
    """

    full_scan_rows: int = 0
    index_lookup_rows: int = 0
    index_access_rows: int = 0
    unclassified_table_access_rows: int = 0

    @property
    def verdict(self) -> IndexUsage:
        """The plan-level index-usage verdict for this summary."""
        if self.full_scan_rows:
            return IndexUsage.FULL_SCAN
        if self.index_lookup_rows:
            return IndexUsage.INDEX_WITH_LOOKUP
        if self.unclassified_table_access_rows:
            return IndexUsage.UNKNOWN
        if self.index_access_rows:
            return IndexUsage.COVERING_INDEX
        return IndexUsage.UNKNOWN

    @classmethod
    def from_access_kinds(cls, kinds: Sequence[OraclePlanAccessKind]) -> "OraclePlanAccessSummary":
        """Aggregate the access kinds of every row into one summary."""
        full_scan_rows = 0
        index_lookup_rows = 0
        index_access_rows = 0
        unclassified_table_access_rows = 0
        for kind in kinds:
            if kind is OraclePlanAccessKind.FULL_SCAN:
                full_scan_rows += 1
            elif kind is OraclePlanAccessKind.INDEX_LOOKUP:
                index_lookup_rows += 1
            elif kind is OraclePlanAccessKind.INDEX_ACCESS:
                index_access_rows += 1
            elif kind is OraclePlanAccessKind.UNCLASSIFIED_TABLE_ACCESS:
                unclassified_table_access_rows += 1
        return cls(
            full_scan_rows=full_scan_rows,
            index_lookup_rows=index_lookup_rows,
            index_access_rows=index_access_rows,
            unclassified_table_access_rows=unclassified_table_access_rows,
        )


class OracleExplainResult(BaseExplainResult):
    """An Oracle EXPLAIN PLAN result, with the plan as PLAN_TABLE rows.

    ``statement_id`` names the ``PLAN_TABLE`` rows the plan was written under;
    ``rows`` is the flat row list, ordered by ``ID`` exactly as the query
    returned it.  ``raw_rows`` keeps the dictionary-shaped cells for facts the
    typed model does not declare (``OTHER_XML`` and anything a caller added to
    its own PLAN_TABLE projection).

    The inherited ``raw_rows`` / ``sql`` / ``duration`` slots default to empty
    values here so an already-established caller that constructs a result from
    ``statement_id`` and ``rows`` alone keeps working; the backend always
    fills all three.
    """

    statement_id: str = "DEFAULT"
    plan_id: Optional[int] = None
    timestamp: Optional[str] = None
    remarks: Optional[str] = None
    rows: List[OracleExplainRow] = Field(default_factory=list)
    root: Optional[OracleExplainRow] = None

    raw_rows: List[Dict[str, Any]] = Field(default_factory=list)
    sql: str = ""
    duration: float = 0.0

    # ------------------------------------------------------------------
    # Construction
    # ------------------------------------------------------------------

    @classmethod
    def from_rows(
        cls, rows: List[Dict[str, Any]], statement_id: str = "DEFAULT"
    ) -> "OracleExplainResult":
        """Create a result from raw PLAN_TABLE rows, then create the tree."""
        result = cls(
            statement_id=statement_id,
            rows=[OracleExplainRow.from_plan_table_row(row) for row in rows],
        )
        return result.create_tree()

    @classmethod
    def from_raw_rows(
        cls,
        raw_rows: Sequence[Dict[str, Any]],
        sql: str,
        duration: float,
        statement_id: str = "DEFAULT",
    ) -> "OracleExplainResult":
        """Create a result from the rows the backend's PLAN_TABLE read returned."""
        result = cls(
            raw_rows=list(raw_rows),
            sql=sql,
            duration=duration,
            statement_id=statement_id,
            rows=[OracleExplainRow.from_plan_table_row(row) for row in raw_rows],
        )
        return result.create_tree()

    def create_tree(self) -> "OracleExplainResult":
        """Fill ``children`` from ``PARENT_ID`` and pick the root row."""
        if not self.rows:
            self.root = None
            return self

        rows_by_id = {row.id: row for row in self.rows if row.id is not None}
        for row in self.rows:
            if row.parent_id is None:
                continue
            parent = rows_by_id.get(row.parent_id)
            if parent is not None and parent is not row:
                parent.children.append(row)

        self.root = next(
            (row for row in self.rows if row.parent_id is None or row.parent_id == 0),
            self.rows[0],
        )
        return self

    # ------------------------------------------------------------------
    # Plan-level facts (kept from the earlier API)
    # ------------------------------------------------------------------

    def get_operation_count(self) -> int:
        """The number of PLAN_TABLE rows in this plan."""
        return len(self.rows)

    def find_operations(self, operation_type: str) -> List[OracleExplainRow]:
        """Every row whose OPERATION matches *operation_type*."""
        normalized = OraclePlanOperationCatalogue.normalized(operation_type)
        return [
            row
            for row in self.rows
            if OraclePlanOperationCatalogue.normalized(row.operation) == normalized
        ]

    def find_full_scans(self) -> List[OracleExplainRow]:
        """Every full-scan relation access in the plan."""
        return [row for row in self.rows if row.is_full_scan()]

    def find_index_scans(self) -> List[OracleExplainRow]:
        """Every row the legacy index-scan predicate reports."""
        return [row for row in self.rows if row.is_index_scan()]

    def find_joins(self) -> List[OracleExplainRow]:
        """Every join operation in the plan."""
        return [row for row in self.rows if row.is_join()]

    def get_total_cost(self) -> float:
        """The plan's total estimated cost, summed over the rows."""
        if self.root is not None:
            return self.root.get_total_cost()
        return sum((OracleExplainRow.as_number(row.cost) or 0.0) for row in self.rows)

    def has_full_scan(self) -> bool:
        """Whether the plan contains a full relation scan."""
        return any(row.is_full_scan() for row in self.rows)

    def get_tables_accessed(self) -> List[str]:
        """The relation names the plan accesses, sorted."""
        tables = {
            row.object_name
            for row in self.rows
            if OraclePlanOperationCatalogue.is_table_access(row.operation) and row.object_name
        }
        return sorted(tables)

    def get_indexes_used(self) -> List[str]:
        """The index names the plan reads, sorted."""
        indexes = {
            row.object_name
            for row in self.rows
            if OraclePlanOperationCatalogue.normalized(row.operation)
            == OraclePlanOperationCatalogue.INDEX
            and row.object_name
        }
        return sorted(indexes)

    def get_summary(self) -> Dict[str, Any]:
        """The plan's row counts and the objects it touches."""
        return {
            "operation_count": self.get_operation_count(),
            "total_cost": self.get_total_cost(),
            "full_scans": len(self.find_full_scans()),
            "index_scans": len(self.find_index_scans()),
            "joins": len(self.find_joins()),
            "tables_accessed": self.get_tables_accessed(),
            "indexes_used": self.get_indexes_used(),
        }

    # ------------------------------------------------------------------
    # Index-usage analysis
    # ------------------------------------------------------------------

    def ancestor_rows(self, row: OracleExplainRow) -> List[OracleExplainRow]:
        """The ancestors of *row*, nearest first, resolved through PARENT_ID.

        The walk stops at a missing parent, the root (``PARENT_ID IS NULL`` or
        ``0``) or a cycle.  Oracle's root row (``ID = 0``) is included when it
        exists, because a lookup above a table access can make an index scan
        beneath it a lookup.
        """
        ancestors: List[OracleExplainRow] = []
        seen = set()
        rows_by_id = {candidate.id: candidate for candidate in self.rows if candidate.id is not None}
        current = row
        while True:
            parent_id = current.parent_id
            if parent_id is None or parent_id in seen:
                break
            seen.add(parent_id)
            parent = rows_by_id.get(parent_id)
            if parent is None or parent is row:
                break
            ancestors.append(parent)
            current = parent
        return ancestors

    def has_lookup_ancestor(self, row: OracleExplainRow) -> bool:
        """Whether a ``TABLE ACCESS BY INDEX ROWID`` step sits above *row*."""
        return any(
            OraclePlanOperationCatalogue.is_index_lookup(ancestor.operation, ancestor.options)
            for ancestor in self.ancestor_rows(row)
        )

    def row_access_kind(self, row: OracleExplainRow) -> OraclePlanAccessKind:
        """The relation access *row* contributes to the plan."""
        catalogue = OraclePlanOperationCatalogue
        if catalogue.is_full_scan(row.operation, row.options):
            return OraclePlanAccessKind.FULL_SCAN
        if catalogue.is_index_lookup(row.operation, row.options):
            return OraclePlanAccessKind.INDEX_LOOKUP
        if catalogue.is_index_access(row.operation, row.options):
            if self.has_lookup_ancestor(row):
                return OraclePlanAccessKind.INDEX_LOOKUP
            return OraclePlanAccessKind.INDEX_ACCESS
        if catalogue.is_table_access(row.operation):
            return OraclePlanAccessKind.UNCLASSIFIED_TABLE_ACCESS
        return OraclePlanAccessKind.STRUCTURAL

    def row_index_usage(self, row: OracleExplainRow) -> IndexUsage:
        """Classify one row's contribution as an :class:`IndexUsage` member.

        A structural row (``SELECT STATEMENT``, ``SORT``, a join, ...) is
        ``UNKNOWN``: it is not a relation access, so it neither proves nor
        refutes anything about index use.
        """
        kind = self.row_access_kind(row)
        if kind is OraclePlanAccessKind.FULL_SCAN:
            return IndexUsage.FULL_SCAN
        if kind is OraclePlanAccessKind.INDEX_LOOKUP:
            return IndexUsage.INDEX_WITH_LOOKUP
        if kind is OraclePlanAccessKind.INDEX_ACCESS:
            return IndexUsage.COVERING_INDEX
        return IndexUsage.UNKNOWN

    def access_summary(self) -> OraclePlanAccessSummary:
        """Aggregate every row's access kind into one summary."""
        return OraclePlanAccessSummary.from_access_kinds(
            [self.row_access_kind(row) for row in self.rows]
        )

    def analyze_index_usage(self) -> IndexUsage:
        """The plan-level index-usage verdict."""
        return self.access_summary().verdict

    @property
    def is_full_scan(self) -> bool:
        """``True`` when the plan contains a full relation scan."""
        return self.analyze_index_usage().is_full_scan

    @property
    def is_index_used(self) -> bool:
        """``True`` when the plan uses an index (covering or with lookup)."""
        return self.analyze_index_usage().is_index_used

    @property
    def is_covering_index(self) -> bool:
        """``True`` when the plan's index accesses need no table lookup."""
        return self.analyze_index_usage().is_covering_index


OracleExplainRow.model_rebuild()

__all__ = [
    "OracleExplainResult",
    "OracleExplainRow",
    "OraclePlanAccessKind",
    "OraclePlanAccessSummary",
    "OraclePlanOperationCatalogue",
    "PlanTableNumber",
]
