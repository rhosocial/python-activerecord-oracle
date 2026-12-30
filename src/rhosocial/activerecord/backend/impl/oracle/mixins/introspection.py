# src/rhosocial/activerecord/backend/impl/oracle/mixins/introspection.py
"""Oracle dialect introspection capability declaration and query formatting.

Implements the ``format_*_query`` methods consumed by the core introspector
base class via the Expression→Dialect path. All queries target the Oracle
data dictionary (``ALL_TABLES``, ``ALL_TAB_COLUMNS``, ``ALL_INDEXES``, ...)
filtered by the current schema owner.

Each query is an expression tree -- projections are ``Column`` /
``FunctionCall`` nodes, filters are predicate nodes, ordering is an
``OrderByClause`` -- so what a query asks is a structure rather than text
reassembled one clause at a time. The dialect only spells the tree
(org rules §16.2).

Two spellings are deliberate. Dictionary views are named with
``name_need_quote=False``: Oracle's dictionary names are already upper case, and
a quoted ``"V$PARAMETER"`` would ask for a table literally called that, which
does not exist. And a table qualifier travels in ``Column``'s ``table`` field
rather than inside the column name, so a joined read formats
``"T"."TABLE_NAME"`` instead of one dotted identifier.
"""
from typing import List, Optional, Tuple, TYPE_CHECKING

if TYPE_CHECKING:
    from rhosocial.activerecord.backend.introspection.types import IntrospectionScope
    from rhosocial.activerecord.backend.expression.introspection import (
        DatabaseInfoQueryStatement,
        TableListQueryStatement,
        ColumnInfoQueryStatement,
        ColumnDataProfileQueryStatement,
        ColumnValueSampleQueryStatement,
        IndexInfoQueryStatement,
        ForeignKeyQueryStatement,
        ViewListQueryStatement,
        ViewInfoQueryStatement,
        TriggerListQueryStatement,
    )
    from ..expression.introspection import (
        OracleConstraintListQueryStatement,
        OracleDomainExistsQueryStatement,
        OracleIndexExistsQueryStatement,
        OracleIndexStateQueryStatement,
        OraclePackageListQueryStatement,
        OraclePartitionListQueryStatement,
        OraclePrimaryKeyQueryStatement,
        OracleRoutineListQueryStatement,
        OracleSchemaListQueryStatement,
        OracleSequenceInfoQueryStatement,
        OracleSequenceListQueryStatement,
        OracleSynonymInfoQueryStatement,
        OracleSynonymListQueryStatement,
        OracleTableExistsQueryStatement,
        OracleTableStateQueryStatement,
        OracleTablespaceExistsQueryStatement,
        OracleTypeListQueryStatement,
    )

_SYSTEM_OWNERS = (
    "SYS", "SYSTEM", "XDB", "MDSYS", "CTXSYS", "ORDSYS", "OUTLN", "DBSNMP",
    "APPQOSSYS", "AUDSYS", "GSMADMIN_INTERNAL", "LBACSYS", "OLAPSYS",
    "ORDDATA", "WMSYS",
)

#: The six positions every side of the table-list query projects, in order.
#: Both sides of the ``UNION ALL`` name the same aliases in the same sequence,
#: which is what makes the compound query legal and the outer projection able to
#: address them by name.
_TABLE_LIST_PROJECTION = (
    "TABLE_NAME", "TABLE_TYPE", "COMMENTS", "NUM_ROWS", "DATA_LENGTH",
    "LAST_ANALYZED",
)


class OracleIntrospectionMixin:
    """Oracle introspection capabilities backed by the data dictionary.

    The Structure and DataProfile families are claimed: the ``ALL_*``
    catalogue and the two row-reading statements answer them. The
    OperationalStats and DdlExtraction families are **refused as families** --
    every probe answers ``False`` and every formatter refuses -- because the
    source is a ``GV$``/``V$`` performance view or a ``DBMS_METADATA``
    procedure that schema-scoped ``SELECT`` statements cannot reach. Core's
    composition mixin still makes every member structurally reachable; that
    is not the same as an answer, and the per-probe docstrings below record
    the cause.
    """

    __capability_kind__ = "container"

    # ========== Capability Detection ==========

    def supports_introspection(self) -> bool:
        return True

    def supports_database_info(self) -> bool:
        return True

    def supports_table_introspection(self) -> bool:
        return True

    def supports_column_introspection(self) -> bool:
        return True

    def supports_index_introspection(self) -> bool:
        return True

    def supports_foreign_key_introspection(self) -> bool:
        return True

    def supports_view_introspection(self) -> bool:
        return True

    def supports_trigger_introspection(self) -> bool:
        return True

    def supports_type_introspection(self) -> bool:
        """Oracle answers for named types from ``ALL_TYPES``/``ALL_COLL_TYPES``.

        Object types, nested table types and VARRAYs are dictionary objects
        in their own right, so this is a real family rather than a projection
        of columns. Attributes come from ``ALL_TYPE_ATTRS`` and the compile
        status from ``ALL_OBJECTS``; the same view pair answers every
        supported version.
        """
        return True

    def supports_constraint_introspection(self) -> bool:
        """Oracle answers for constraints from ``ALL_CONSTRAINTS``.

        Primary keys, unique keys, check constraints and foreign keys are one
        declaration family in this engine. The index and foreign-key
        families stay separate: an index answers how a key is enforced and a
        foreign key answers its referenced detail, while this family answers
        the constraint itself.
        """
        return True

    def supports_table_storage_introspection(self) -> bool:
        """``ALL_TABLES.BLOCKS`` times the tablespace's block size answers.

        The capability for the per-table storage family: Oracle's block
        counts are only bytes once the tablespace's own ``BLOCK_SIZE``
        multiplies them, which the table listing now joins in. The split
        slots stay ``None`` -- ``ALL_INDEXES`` is a family of its own rather
        than a stored complement of the table's blocks, so
        ``data_size_bytes`` and ``index_size_bytes`` have no allocation-
        level fact to carry, and ``None`` says so rather than an estimate.
        """
        return True

    def supports_column_data_profile(self) -> bool:
        """``ALL_TAB_COLUMNS`` answers the profile without reading rows.

        One dictionary row per column carries ``NUM_DISTINCT``, ``NUM_NULLS``,
        ``SAMPLE_SIZE`` and ``LAST_ANALYZED``, so profiling a table costs one
        catalogue read however large the table is -- the same shape as
        PostgreSQL's ``pg_stats``. ``SAMPLE_SIZE`` counts only the sampled
        rows that were not null, so the fraction the parser reports divides
        the nulls by ``NUM_NULLS + SAMPLE_SIZE``; see its docstring for the
        trap that arithmetic avoids.

        Every figure is an *estimate* of the last statistics gathering, not a
        count of the rows as they are now, which is why the parser labels the
        family ``ESTIMATE`` and carries ``LAST_ANALYZED`` beside it. A table
        that was never analysed still has rows in this view -- one per column,
        with every statistics column NULL -- so the answer is a profile whose
        figures are all ``None`` and whose ``source`` is ``UNKNOWN``. That is
        deliberately different from PostgreSQL, where an unanalysed table has
        no ``pg_stats`` row and the answer is empty: the dictionary lists the
        columns either way, and hiding them would say Oracle could not name
        the column it just named.

        ``min_value``/``max_value`` are **not** answered. The dictionary
        holds them in ``LOW_VALUE``/``HIGH_VALUE`` as RAW, in the column's
        internal encoding, and converting that needs
        ``DBMS_STATS.CONVERT_RAW_VALUE`` -- a PL/SQL procedure whose result
        type depends on the column's type, so no ``SELECT`` can call it. The
        slot stays ``None`` rather than carrying RAW bytes cast to text,
        which would be a value nobody could compare.
        """
        return True

    def supports_column_value_sample(self) -> bool:
        """Oracle keeps no most-common-values list, so this is a scan.

        Nothing in the dictionary holds the frequent values -- only how many
        distinct ones there are -- so the listing is a ``GROUP BY`` over the
        column with ``COUNT(*)``, ordered by that count and bounded by
        ``FETCH FIRST ... ROWS ONLY``. It reads every row of the table, which
        makes it the most expensive question this backend answers about a
        column -- possibly by orders of magnitude, and on a large table it
        may never be worth asking. That cost is why it is a probe of its own
        rather than part of the profile: a caller who wants the cheap
        catalogue figures must not pay for this one.

        The bound needs 12c or later, and the formatter says so by refusing a
        pre-12c server rather than emitting the malformed ``ROWNUM`` fallback
        this dialect's pagination mixin would append after the ``ORDER BY``.
        The probe still answers for the capability: the question is
        answerable on any Oracle, and it is the *bounded* spelling that has a
        version. Read the formatter's error if that server is 11g.
        """
        return True

    def supports_join_coverage(self) -> bool:
        """False: the two-sided statement is not written for Oracle yet.

        The engine can measure the overlap -- group both columns, intersect
        the domains -- so this is a missing statement rather than a missing
        capability. Answering ``True`` would promise a formatter that does
        not exist, which is exactly the "declared but not formatted" shape the
        roundtrip walk rejects; the probe stays ``False`` until the statement
        is written. The measurement is a double scan of two tables, so it
        belongs behind an explicit call and not in any automatic pass.
        """
        return False

    # The rest of core's OperationalStats and DdlExtraction families are
    # *refused as families* here, not merely left partly unimplemented: every
    # probe in each family answers ``False`` and every formatter refuses, so
    # the classification callers see is a refusal -- core's composition mixin
    # makes the members reachable, but an answer of ``False`` is what a family
    # claim is judged by. The cause is one of two sources this mixin cannot
    # reach. Either the answer lives in the GV$/V$ dynamic performance views
    # -- counters about the instance this session attached to, not a
    # schema-scoped catalogue the dictionary shape this mixin composes can
    # name -- or it lives behind ``DBMS_METADATA``, a PL/SQL call whose result
    # no SELECT can return. No statement for either shape exists in this
    # dialect, so each probe answers ``False``: a caller that gates on it
    # refuses the family before constructing a statement the dispatch could not
    # format. The roundtrip suite pins every one of those statement classes as
    # a non-format, so a probe answering ``True`` here would trade one clear
    # refusal for a run that fails mid-query -- the defect the capability
    # question exists to prevent. The day a statement is written, its probe
    # flips with it; the two moves are one decision.

    def supports_unused_indexes_detection(self) -> bool:
        """False: index use is instance state, recorded in V$ views.

        ``V$OBJECT_USAGE`` (and its instance-wide siblings from 19c) holds
        whether an index has served a query *on this instance, since this
        instance's counters were last reset* -- a live measurement, not a
        dictionary row. The statement layer here spells dictionary reads, so
        the family has nothing to be asked with and the probe declines it.
        """
        return False

    def supports_table_stats(self) -> bool:
        """False: the per-segment use counters are V$ facts, not catalogue rows.

        ``V$SEGSTAT``/``V$SEGMENT_STATISTICS`` carry the counters the family
        asks for, keyed by what the instance has observed. They are dynamic
        performance views -- priced per read and scoped to the session's
        view of the instance -- which is a source the dictionary-shaped
        statement layer does not reach, so the probe stays ``False``.
        """
        return False

    def supports_runtime_stats(self) -> bool:
        """False: the live measurements describe the instance, via V$ views.

        ``V$SYSSTAT`` and its siblings answer "how is this instance
        behaving", which is a question about the connection's host process
        rather than about a schema's contents. No statement in this dialect
        spells it, so answering ``True`` would advertise a family the
        introspector could only fail on; the probe declines instead.
        """
        return False

    def supports_index_stats(self) -> bool:
        """False: per-index use counters are GV$/V$ state, not the dictionary.

        Same source and same reason as :meth:`supports_table_stats`: the
        counters live in the performance views, and the schema-scoped
        statement shape this mixin composes has no slot for them.
        """
        return False

    def supports_object_dependencies(self) -> bool:
        """False: the edges exist in ALL_DEPENDENCIES, the statement does not.

        This one is a missing statement rather than an unreachable source --
        ``ALL_DEPENDENCIES`` is an ordinary dictionary view a SELECT could
        read. Until that statement is written the probe answers ``False``,
        for the reason :meth:`supports_join_coverage` records: a ``True``
        would promise a formatter the dispatch cannot find.
        """
        return False

    def supports_ddl_extraction(self) -> bool:
        """False: Oracle keeps DDL behind DBMS_METADATA, a PL/SQL call.

        ``DBMS_METADATA.GET_DDL`` is a procedure whose result no SELECT can
        return, and no dictionary view stores the text. Reassembling a
        ``CREATE TABLE`` from the dictionary columns was rejected for the
        reason core rejects assemblies everywhere: this engine has the real
        statement, and an assembly that reads as authoritative is worse than
        an honest refusal. With neither source reachable from a SELECT there
        is nothing to format, so the probe answers ``False``. Both of the
        family's probes (this one and :meth:`supports_ddl_extraction_native`)
        answer ``False`` and its formatter refuses, so the family is refused
        as a family rather than claimed with a partly implemented member.
        """
        return False

    def get_supported_introspection_scopes(self) -> List["IntrospectionScope"]:
        from rhosocial.activerecord.backend.introspection.types import IntrospectionScope

        return [
            IntrospectionScope.DATABASE,
            IntrospectionScope.TABLE,
            IntrospectionScope.COLUMN,
            IntrospectionScope.INDEX,
            IntrospectionScope.FOREIGN_KEY,
            IntrospectionScope.VIEW,
            IntrospectionScope.TRIGGER,
        ]

    # ========== Shared constructing blocks ==========

    def _relation(self, name: str, alias: Optional[str] = None):
        """A data-dictionary view as a ``FROM`` source.

        The name is written bare. Oracle stores these names in upper case and
        folds an unquoted identifier to the same, so the bare spelling resolves;
        quoting would instead ask for that exact name, and ``V$...``/``NLS_...``
        names are not identifiers a quoted reference can reach.
        """
        from rhosocial.activerecord.backend.expression import NamedRelationRef
        from rhosocial.activerecord.backend.expression.objects import Table

        return NamedRelationRef(
            self,
            Table(self, name, name_need_quote=False),
            alias=alias,
            alias_need_quote=False,
        )

    def _column(self, name: str, table: Optional[str] = None, alias: Optional[str] = None):
        """A dictionary column, qualified by a table alias when the read is joined."""
        from rhosocial.activerecord.backend.expression import Column

        return Column(self, name, table, alias=alias)

    def _equals(self, left, right):
        """``left = right`` as a predicate node."""
        from rhosocial.activerecord.backend.expression import ComparisonPredicate

        return ComparisonPredicate(self, "eq", left, right)

    def _all_of(self, *predicates):
        """The conjunction of the given predicates, or ``None`` when there are none."""
        from rhosocial.activerecord.backend.expression import LogicalPredicate

        kept = [p for p in predicates if p is not None]
        if not kept:
            return None
        return LogicalPredicate(self, "AND", *kept)

    def _where(self, *predicates):
        """A ``WhereClause`` over the conjunction, or ``None`` for an unfiltered read."""
        from rhosocial.activerecord.backend.expression import WhereClause

        condition = self._all_of(*predicates)
        return None if condition is None else WhereClause(self, condition)

    def _owner_predicate(self, schema: str, owner_column, include_system: bool):
        """The owner narrowing every dictionary read here applies.

        A named schema is an equality against a **bound** value -- the caller's
        schema is request data and never SQL text. With no schema, the system
        owners are excluded through ``NOT IN`` over the same bound list, in the
        same order, that the concatenated form bound.
        """
        from rhosocial.activerecord.backend.expression import (
            InPredicate, Parameter, LogicalPredicate,
        )

        if schema:
            return self._equals(owner_column, Parameter(self, str(schema).upper()))
        if include_system:
            return None
        return LogicalPredicate(
            self,
            "NOT",
            InPredicate(self, owner_column, Parameter(self, _SYSTEM_OWNERS)),
        )

    def _constant(self, value, alias: str, data_type):
        """A constant projection carrying *alias* and a declared type.

        A ``Parameter`` has no name to give -- a literal is the one node with
        nothing to alias -- so the constant is cast to the type the position
        declares and the cast carries the alias. Declaring the type is also what
        lets the two sides of a ``UNION ALL`` agree: Oracle wants the branches to
        agree on type, and an untyped ``NULL`` leaves that to inference.
        """
        from rhosocial.activerecord.backend.expression import Parameter, cast

        return cast(self, Parameter(self, value, inline=True), data_type).as_(alias)

    def _not_a_materialized_view(self, schema: str, include_system: bool):
        """The predicate that keeps materialized views off the table side.

        ``ALL_TABLES`` describes a materialized view too: an MV has a table
        segment, so it is listed with the ordinary tables under object type
        ``TABLE``. The listing reads MVs from a side of their own, so the table
        side subtracts them by name -- otherwise each MV would answer twice,
        once as a table and once as itself. The names come from a subquery
        filtered by the same owner predicate as every other dictionary read,
        and travel as binds.
        """
        from rhosocial.activerecord.backend.expression import (
            InPredicate, LogicalPredicate, QueryStatement, Subquery,
        )

        materialized_view_names = Subquery(
            self,
            QueryStatement(
                self,
                select=[self._column("mview_name", "mv")],
                from_=self._relation("all_mviews", "mv"),
                where=self._where(
                    self._owner_predicate(
                        schema, self._column("OWNER", "mv"), include_system
                    )
                ),
            ),
        )
        return LogicalPredicate(
            self,
            "NOT",
            InPredicate(self, self._column("table_name", "t"), materialized_view_names),
        )

    # ========== Query Formatting ==========

    def format_database_info_query_statement(
        self, expr: "DatabaseInfoQueryStatement"
    ) -> Tuple[str, tuple]:
        """Format database information query (NLS settings).

        Four scalar subreads of ``V$NLS_PARAMETERS`` projected from ``DUAL``.
        Each subread is a ``QueryStatement`` used as a value -- which is what a
        scalar subquery is -- rather than text spliced into an outer string.
        """
        from rhosocial.activerecord.backend.expression import (
            Parameter, QueryStatement, Subquery,
        )

        settings = (
            ("CHARSET", "NLS_CHARACTERSET"),
            ("NCHAR_CHARSET", "NLS_NCHAR_CHARACTERSET"),
            ("LANGUAGE", "NLS_LANGUAGE"),
            ("TERRITORY", "NLS_TERRITORY"),
        )
        projections = [
            Subquery(
                self,
                QueryStatement(
                    self,
                    select=[self._column("value")],
                    from_=self._relation("v$nls_parameters"),
                    where=self._where(
                        self._equals(
                            self._column("parameter"),
                            Parameter(self, parameter, inline=True),
                        )
                    ),
                ),
                alias=alias,
            )
            for alias, parameter in settings
        ]
        return QueryStatement(
            self, select=projections, from_=self._relation("dual")
        ).to_sql()

    def format_table_list_query_statement(self, expr: "TableListQueryStatement") -> Tuple[str, tuple]:
        """Format table (and optionally view) list query.

        Each side of the answer knows what it is reading, and says so in
        ``TABLE_TYPE`` rather than leaving every row to be called a base table:
        ordinary tables come from ``ALL_TABLES`` left-joined to
        ``ALL_TAB_COMMENTS`` for the comment, views from ``ALL_VIEWS`` and
        materialized views from ``ALL_MVIEWS``. ``ALL_TABLES`` also lists
        materialized views -- an MV is stored as a table segment -- so they are
        subtracted from the table side by name, or one MV would be reported
        twice: once as a table and once as the MV it is.

        All sides name the same six aliases in the same order. When more than
        one is wanted they are a ``UNION ALL`` and the outer query sorts the
        result, because ordering a compound query belongs to the statement
        around it.
        """
        from rhosocial.activerecord.backend.expression import (
            ArithmeticOperation, JoinClause, JoinType, OrderByClause,
            QueryStatement, SetOperation, Subquery,
        )
        from rhosocial.activerecord.backend.expression.sources import (
            SetOperationKind,
        )
        from rhosocial.activerecord.backend.expression.types import (
            DateType, DecimalType, VarCharType,
        )

        params = expr.get_params()
        schema = params.get("schema") or ""
        include_views = params.get("include_views", True)
        include_system = params.get("include_system", False)
        table_type = (params.get("table_type") or "").upper()

        want_tables = table_type not in ("VIEW", "MATERIALIZED VIEW")
        want_views = (include_views or table_type == "VIEW") and table_type != "MATERIALIZED VIEW"
        want_mviews = (
            include_views or table_type == "MATERIALIZED VIEW"
        ) and table_type != "VIEW"

        sides = []
        if want_tables:
            comment_join = JoinClause(
                self,
                left_table=self._relation("all_tables", "t"),
                right_table=self._relation("all_tab_comments", "c"),
                join_type=JoinType.LEFT,
                condition=self._all_of(
                    self._equals(
                        self._column("table_name", "t"), self._column("table_name", "c")
                    ),
                    self._equals(self._column("owner", "t"), self._column("owner", "c")),
                ),
            )
            # The tablespace's own block size, read rather than assumed:
            # ``blocks`` counts 8 KiB units only on the default block size,
            # and a database created with a different one made every size
            # this listing reported wrong by that ratio.
            # ``USER_TABLESPACES`` is the view of them, because it is the one
            # every session can read -- ``ALL_TABLESPACES`` was measured to be
            # unreadable on a live server (ORA-00942), which is a refusal the
            # slot must be able to give rather than a reason to guess the
            # 8192 back in. A LEFT JOIN keeps a table whose tablespace the
            # session cannot see: its block size is null, the product is
            # null, and the slot says so.
            table_join = JoinClause(
                self,
                left_table=comment_join,
                right_table=self._relation("user_tablespaces", "ts"),
                join_type=JoinType.LEFT,
                condition=self._equals(
                    self._column("tablespace_name", "t"),
                    self._column("tablespace_name", "ts"),
                ),
            )
            sides.append(
                (
                    [
                        self._column("table_name", "t", "TABLE_NAME"),
                        self._constant("TABLE", "TABLE_TYPE", VarCharType(self, 30)),
                        self._column("comments", "c", "COMMENTS"),
                        self._column("num_rows", "t", "NUM_ROWS"),
                        ArithmeticOperation(
                            self,
                            "mul",
                            self._column("blocks", "t"),
                            self._column("block_size", "ts"),
                        ).as_("DATA_LENGTH"),
                        self._column("last_analyzed", "t", "LAST_ANALYZED"),
                    ],
                    table_join,
                    self._where(
                        self._owner_predicate(
                            schema, self._column("OWNER", "t"), include_system
                        ),
                        self._not_a_materialized_view(schema, include_system),
                    ),
                )
            )
        if want_views:
            sides.append(
                (
                    [
                        self._column("view_name", "v", "TABLE_NAME"),
                        self._constant("VIEW", "TABLE_TYPE", VarCharType(self, 30)),
                        self._constant(None, "COMMENTS", VarCharType(self, 4000)),
                        self._constant(None, "NUM_ROWS", DecimalType(self)),
                        self._constant(None, "DATA_LENGTH", DecimalType(self)),
                        self._constant(None, "LAST_ANALYZED", DateType(self)),
                    ],
                    self._relation("all_views", "v"),
                    self._where(
                        self._owner_predicate(
                            schema, self._column("OWNER", "v"), include_system
                        )
                    ),
                )
            )
        if want_mviews:
            sides.append(
                (
                    [
                        self._column("mview_name", "mv", "TABLE_NAME"),
                        self._constant("MATERIALIZED VIEW", "TABLE_TYPE", VarCharType(self, 30)),
                        self._constant(None, "COMMENTS", VarCharType(self, 4000)),
                        self._constant(None, "NUM_ROWS", DecimalType(self)),
                        self._constant(None, "DATA_LENGTH", DecimalType(self)),
                        self._constant(None, "LAST_ANALYZED", DateType(self)),
                    ],
                    self._relation("all_mviews", "mv"),
                    self._where(
                        self._owner_predicate(
                            schema, self._column("OWNER", "mv"), include_system
                        )
                    ),
                )
            )

        first = QueryStatement(
            self, select=sides[0][0], from_=sides[0][1], where=sides[0][2]
        )
        if len(sides) == 1:
            return QueryStatement(
                self,
                select=sides[0][0],
                from_=sides[0][1],
                where=sides[0][2],
                order_by=OrderByClause(self, [self._column("TABLE_NAME")]),
            ).to_sql()

        # More than one side: each becomes a query over its own relation, their
        # UNION ALL is the FROM of the statement that sorts the result. The
        # compound query itself carries no ordering -- Oracle applies one
        # ORDER BY to the whole compound, which is why it belongs here rather
        # than to any one side.
        #
        # The set operation is wrapped in a ``Subquery`` because Oracle requires
        # a derived table to carry an alias (``ORA-00907`` otherwise), and the
        # alias is also what the outer projection is allowed to name.
        compound = first
        for projection, source, where in sides[1:]:
            compound = SetOperation(
                self,
                op=SetOperationKind.UNION_ALL,
                left=compound,
                right=QueryStatement(self, select=projection, from_=source, where=where),
            )
        return QueryStatement(
            self,
            select=[self._column(alias) for alias in _TABLE_LIST_PROJECTION],
            from_=Subquery(
                self,
                compound,
                alias="TABLE_LIST",
            ),
            order_by=OrderByClause(self, [self._column("TABLE_NAME")]),
        ).to_sql()

    def format_column_info_query_statement(
        self, expr: "ColumnInfoQueryStatement"
    ) -> Tuple[str, tuple]:
        """Format column information query."""
        from rhosocial.activerecord.backend.expression import (
            Parameter, OrderByClause, QueryStatement,
        )

        params = expr.get_params()
        table_name = params.get("table_name", "")
        schema = params.get("schema", "")

        projection = [
            self._column(name, alias=name)
            for name in (
                "column_name", "data_type", "data_type_mod", "data_type_owner",
                "data_length", "data_precision", "data_scale", "nullable",
                "column_id", "default_length", "data_default", "num_distinct",
                "low_value", "high_value", "density", "num_nulls", "num_buckets",
                "last_analyzed", "sample_size", "character_set_name",
                "char_col_decl_length", "global_stats", "user_stats",
                "data_upgraded", "avg_col_len", "char_length", "char_used",
                "v80_fmt_image", "histogram", "default_on_null",
                "identity_column", "evaluation_edition", "unusable_before",
                "unusable_beginning", "collation",
            )
        ]
        return QueryStatement(
            self,
            select=projection,
            from_=self._relation("all_tab_columns"),
            where=self._where(
                self._equals(
                    self._column("table_name"), Parameter(self, str(table_name).upper())
                ),
                self._equals(
                    self._column("owner"), Parameter(self, str(schema).upper())
                ),
            ),
            order_by=OrderByClause(self, [self._column("column_id")]),
        ).to_sql()

    # ------------------------------------------------------------------ #
    # Data profiles -- what the columns hold, as the last statistics say
    #
    # ``ALL_TAB_COLUMNS`` keeps one row per column carrying the optimiser's
    # own summary of the data, so the profile costs one dictionary read
    # however large the table is. What it cannot give is min/max:
    # ``LOW_VALUE``/``HIGH_VALUE`` are RAW in the column's internal encoding,
    # and decoding them needs ``DBMS_STATS.CONVERT_RAW_VALUE`` -- a PL/SQL
    # procedure, not something a SELECT can call. Those slots stay None.
    # ------------------------------------------------------------------ #

    #: The positions a per-column statistics read projects, in dictionary
    #: order. ``data_type`` travels beside the figures because it is what
    #: explains the one thing missing: the type the RAW extremes would have
    #: been encoded in had they been decoded.
    _COLUMN_STATS_PROJECTION = (
        "owner", "table_name", "column_name", "data_type", "num_distinct",
        "num_nulls", "sample_size", "last_analyzed", "histogram",
    )

    def format_column_data_profile_query_statement(
        self, expr: "ColumnDataProfileQueryStatement"
    ) -> Tuple[str, tuple]:
        """Format the per-column profile from ``ALL_TAB_COLUMNS``.

        One row per column of the table, projected from the statistics the
        last gathering left: ``NUM_DISTINCT``, ``NUM_NULLS``, ``SAMPLE_SIZE``,
        ``LAST_ANALYZED`` and ``HISTOGRAM``. The figures are read raw rather
        than converted here because two of the conversions need the whole
        row: the null *fraction* is ``NUM_NULLS`` over
        ``NUM_NULLS + SAMPLE_SIZE`` -- ``SAMPLE_SIZE`` excludes the nulls, so
        dividing by it alone would overstate the share -- and that division
        must not run against a zero total, so it belongs in the parser.
        ``NUM_DISTINCT`` means different things depending on whether the
        histogram is ``FREQUENCY`` -- a fact carried by ``HISTOGRAM``, which
        the parser reads.

        ``ALL_TAB_COLUMNS`` rather than ``ALL_TAB_COLS`` on purpose: the
        latter also lists hidden and internal columns, and a profile is the
        counterpart of :meth:`format_column_info_query_statement`, which
        reads this view. The two answers must name the same columns or a
        caller cannot pair a declared shape with what it holds -- the mismatch
        between them is the whole point of the family.

        ``LOW_VALUE``/``HIGH_VALUE`` are deliberately not projected. They are
        RAW: the value in Oracle's internal encoding, so projecting them would
        put bytes where the caller expects a Python value. Decoding needs
        ``DBMS_STATS.CONVERT_RAW_VALUE``, whose result type is the column's
        own, which no single SELECT can call -- so the honest answer is None,
        which the parser fills in and its docstring explains.

        A column the statistics have never seen still has a row here, with
        every statistic NULL; the profile then reports ``None`` throughout
        rather than zeros.
        """
        from rhosocial.activerecord.backend.expression import (
            Parameter, OrderByClause, QueryStatement,
        )

        params = expr.get_params()
        schema = params.get("schema") or ""
        table_name = params.get("table_name", "")

        return QueryStatement(
            self,
            select=[self._column(name) for name in self._COLUMN_STATS_PROJECTION],
            from_=self._relation("all_tab_columns"),
            where=self._where(
                self._equals(
                    self._column("table_name"), Parameter(self, str(table_name).upper())
                ),
                self._equals(self._column("owner"), Parameter(self, str(schema).upper())),
            ),
            # Declared order, so two runs of the same query agree and a caller
            # reading the answer top to bottom sees the table's columns in the
            # order the table declares them.
            order_by=OrderByClause(self, [self._column("column_id")]),
        ).to_sql()

    def format_column_value_sample_query_statement(
        self, expr: "ColumnValueSampleQueryStatement"
    ) -> Tuple[str, tuple]:
        """Format a most-frequent-values listing as a grouped scan.

        Oracle has no kept most-common-values array -- the dictionary records
        how many distinct values a column has, never which ones -- so the
        listing is computed from the rows: one ``GROUP BY`` over the column
        with ``COUNT(*)``, ordered by that count descending and bounded by
        ``FETCH FIRST ... ROWS ONLY``. The bound is spelled through the
        dialect's own pagination mixin, so it stays one decision rather than
        two.

        This is the expensive half of the family: it reads every row of the
        table, where the profile behind it reads one dictionary row per
        column. On a large table it can run for a long time, which is why the
        two are separate probes and this one is only asked for explicitly.

        ``value`` and ``count`` are the output names. NULLs group together,
        as they do in any ``GROUP BY``, so a NULL row in the answer is a real
        member of the column's domain -- the same shape SQLite's aggregate
        produces, and the opposite of PostgreSQL's kept list, which never
        contains one.

        Raises:
            UnsupportedFeatureError: the server predates 12c and therefore has
                no ``FETCH FIRST``. The pre-12c spelling this dialect's
                pagination mixin falls back to appends ``ROWNUM <= n`` after
                the ``ORDER BY``, which Oracle rejects as malformed; refusing
                here turns that into one clear error instead of bad SQL.
        """
        from rhosocial.activerecord.backend.dialect.exceptions import (
            UnsupportedFeatureError,
        )
        from rhosocial.activerecord.backend.expression import (
            FunctionCall, GroupByHavingClause, LimitOffsetClause,
            OrderByClause, QueryStatement, RowCountWildcard,
        )
        from rhosocial.activerecord.backend.expression.objects import Table

        if self.version < (12, 0, 0):
            raise UnsupportedFeatureError(
                self.name,
                "FETCH FIRST ... ROWS ONLY",
                suggestion=(
                    f"Oracle {self.version} has no row-limiting clause; the "
                    "value listing is bounded with FETCH FIRST, which needs "
                    "Oracle 12c or later. Group the column and bound the "
                    "answer yourself on this server."
                ),
            )

        params = expr.get_params()
        schema = params.get("schema") or ""
        table_name = params.get("table_name", "")
        column_name = params.get("column_name", "")
        limit = int(params.get("limit", 100) or 100)

        # The table is user data, but a table reference is an identifier and
        # cannot travel as a bind value; the node upper-cases it the way the
        # dictionary holds it, so ``orders`` and ``ORDERS`` ask one question.
        source = Table(
            self,
            str(table_name).upper(),
            schema_name=str(schema).upper() or None,
        )
        return QueryStatement(
            self,
            select=[
                self._column(column_name, alias="value"),
                FunctionCall(
                    self, "COUNT", RowCountWildcard(self), alias="count"
                ),
            ],
            from_=source,
            group_by_having=GroupByHavingClause(
                self, group_by=[self._column(column_name)]
            ),
            # Ties break by value so two runs of the same query agree; without
            # it the listing of a column whose every value occurs once would
            # be whatever order the scan happened to produce.
            order_by=OrderByClause(
                self,
                [
                    (FunctionCall(self, "COUNT", RowCountWildcard(self)), "desc"),
                    (self._column(column_name), "asc"),
                ],
            ),
            limit_offset=LimitOffsetClause(self, limit=limit),
        ).to_sql()

    def format_primary_key_query_statement(
        self, expr: "OraclePrimaryKeyQueryStatement"
    ) -> Tuple[str, tuple]:
        """The columns of one table's primary key, in key order.

        The key is a constraint, so the two dictionary views are joined on the
        constraint name *and* the owner: a same-named constraint in another
        schema must not contribute a column to this table's key.
        """
        from rhosocial.activerecord.backend.expression import (
            JoinClause, JoinType, Parameter, OrderByClause, QueryStatement,
        )

        params = expr.get_params()
        table_name = params.get("table_name", "")
        schema = params.get("schema", "")

        key_join = JoinClause(
            self,
            left_table=self._relation("all_constraints", "cons"),
            right_table=self._relation("all_cons_columns", "cols"),
            join_type=JoinType.JOIN,
            condition=self._all_of(
                self._equals(
                    self._column("constraint_name", "cons"),
                    self._column("constraint_name", "cols"),
                ),
                self._equals(
                    self._column("owner", "cons"), self._column("owner", "cols")
                ),
            ),
        )
        return QueryStatement(
            self,
            select=[self._column("column_name", "cols")],
            from_=key_join,
            where=self._where(
                self._equals(
                    self._column("table_name", "cons"),
                    Parameter(self, str(table_name).upper()),
                ),
                self._equals(
                    self._column("owner", "cons"), Parameter(self, str(schema).upper())
                ),
                self._equals(
                    self._column("constraint_type", "cons"),
                    Parameter(self, "P", inline=True),
                ),
            ),
            order_by=OrderByClause(self, [self._column("position", "cols")]),
        ).to_sql()

    def format_index_info_query_statement(self, expr: "IndexInfoQueryStatement") -> Tuple[str, tuple]:
        """Format index information query.

        The primary key is a constraint, not an index, so whether an index is
        *the* primary key is answered by ``ALL_CONSTRAINTS`` -- the constraint
        of type ``P`` names the index that enforces it in ``INDEX_NAME``. It is
        a left join, because an ordinary index has no such constraint row, and
        it is narrowed to ``'P'`` so the join cannot multiply the rows of one
        index that also backs a unique constraint. The joined
        ``CONSTRAINT_TYPE`` is projected as ``CONSTRAINT_TYPE`` precisely so the
        parser can tell the two apart.

        Two facts core's ``IndexInfo`` can express need a third source each, and
        both joins are ``LEFT`` so an ordinary index is never dropped:

        * ``ALL_IND_EXPRESSIONS.COLUMN_EXPRESSION`` is the key text of a
          function-based index's column. ``ALL_IND_COLUMNS`` names such a column
          ``SYS_NC...$`` (or by its alias), so the expression has to come from
          the expression view, matched on index owner/name and column position.
        * ``ALL_TABLES.IOT_TYPE`` says the indexed object is index-organized
          (``IOT``, ``IOT_OVERFLOW``, ``IOT_MAPPING``). ``ALL_INDEXES.TABLE_TYPE``
          cannot answer this: in ``ALL_INDEXES`` it is always ``TABLE``.

        ``VISIBILITY`` rides on ``ALL_INDEXES`` itself: ``INVISIBLE`` marks an
        index the optimiser may not choose on its own.
        """
        from rhosocial.activerecord.backend.expression import (
            JoinClause, JoinType, Parameter, OrderByClause, QueryStatement,
        )

        params = expr.get_params()
        table_name = params.get("table_name", "")
        schema = params.get("schema", "")

        index_join = JoinClause(
            self,
            left_table=self._relation("all_indexes", "i"),
            right_table=self._relation("all_ind_columns", "ic"),
            join_type=JoinType.JOIN,
            condition=self._all_of(
                self._equals(
                    self._column("index_name", "i"), self._column("index_name", "ic")
                ),
                self._equals(self._column("owner", "i"), self._column("index_owner", "ic")),
            ),
        )
        with_primary_key = JoinClause(
            self,
            left_table=index_join,
            right_table=self._relation("all_constraints", "cons"),
            join_type=JoinType.LEFT,
            condition=self._all_of(
                self._equals(
                    self._column("index_name", "cons"), self._column("index_name", "i")
                ),
                self._equals(self._column("owner", "cons"), self._column("owner", "i")),
                self._equals(
                    self._column("constraint_type", "cons"),
                    Parameter(self, "P", inline=True),
                ),
            ),
        )
        with_owner_table = JoinClause(
            self,
            left_table=with_primary_key,
            right_table=self._relation("all_tables", "t"),
            join_type=JoinType.LEFT,
            condition=self._all_of(
                self._equals(self._column("owner", "t"), self._column("table_owner", "i")),
                self._equals(self._column("table_name", "t"), self._column("table_name", "i")),
            ),
        )
        with_expression = JoinClause(
            self,
            left_table=with_owner_table,
            right_table=self._relation("all_ind_expressions", "ie"),
            join_type=JoinType.LEFT,
            condition=self._all_of(
                self._equals(self._column("index_owner", "ie"), self._column("owner", "i")),
                self._equals(self._column("index_name", "ie"), self._column("index_name", "i")),
                self._equals(
                    self._column("column_position", "ie"),
                    self._column("column_position", "ic"),
                ),
            ),
        )
        return QueryStatement(
            self,
            select=[
                self._column("index_name", "i", "INDEX_NAME"),
                self._column("index_type", "i", "INDEX_TYPE"),
                self._column("uniqueness", "i", "UNIQUENESS"),
                self._column("constraint_type", "cons", "CONSTRAINT_TYPE"),
                self._column("column_name", "ic", "COLUMN_NAME"),
                self._column("column_position", "ic", "COLUMN_POSITION"),
                self._column("descend", "ic", "DESCEND"),
                self._column("visibility", "i", "VISIBILITY"),
                self._column("iot_type", "t", "IOT_TYPE"),
                self._column("column_expression", "ie", "COLUMN_EXPRESSION"),
            ],
            from_=with_expression,
            where=self._where(
                self._equals(
                    self._column("table_owner", "i"), Parameter(self, str(schema).upper())
                ),
                self._equals(
                    self._column("table_name", "i"), Parameter(self, str(table_name).upper())
                ),
            ),
            order_by=OrderByClause(
                self,
                [self._column("index_name", "i"), self._column("column_position", "ic")],
            ),
        ).to_sql()

    def format_foreign_key_query_statement(
        self, expr: "ForeignKeyQueryStatement"
    ) -> Tuple[str, tuple]:
        """Format foreign key information query."""
        from rhosocial.activerecord.backend.expression import (
            JoinClause, JoinType, Parameter, OrderByClause, QueryStatement,
        )

        params = expr.get_params()
        table_name = params.get("table_name", "")
        schema = params.get("schema", "")

        # Four relations, joined in the order the constraint graph walks them:
        # the constraint, its own columns, the constraint it references, and
        # that constraint's columns.
        constraint_columns = JoinClause(
            self,
            left_table=self._relation("all_constraints", "cons"),
            right_table=self._relation("all_cons_columns", "cols"),
            join_type=JoinType.JOIN,
            condition=self._all_of(
                self._equals(
                    self._column("constraint_name", "cons"),
                    self._column("constraint_name", "cols"),
                ),
                self._equals(self._column("owner", "cons"), self._column("owner", "cols")),
            ),
        )
        with_referenced = JoinClause(
            self,
            left_table=constraint_columns,
            right_table=self._relation("all_constraints", "ref_cons"),
            join_type=JoinType.JOIN,
            condition=self._all_of(
                self._equals(
                    self._column("r_constraint_name", "cons"),
                    self._column("constraint_name", "ref_cons"),
                ),
                self._equals(
                    self._column("r_owner", "cons"), self._column("owner", "ref_cons")
                ),
            ),
        )
        all_four = JoinClause(
            self,
            left_table=with_referenced,
            right_table=self._relation("all_cons_columns", "ref_cols"),
            join_type=JoinType.JOIN,
            condition=self._all_of(
                self._equals(
                    self._column("constraint_name", "ref_cons"),
                    self._column("constraint_name", "ref_cols"),
                ),
                self._equals(
                    self._column("owner", "ref_cons"), self._column("owner", "ref_cols")
                ),
                self._equals(
                    self._column("position", "cols"), self._column("position", "ref_cols")
                ),
            ),
        )
        return QueryStatement(
            self,
            select=[
                self._column("constraint_name", "cons", "CONSTRAINT_NAME"),
                self._column("delete_rule", "cons", "DELETE_RULE"),
                self._column("table_name", "ref_cons", "REFERENCED_TABLE_NAME"),
                self._column("column_name", "cols", "COLUMN_NAME"),
                self._column("column_name", "ref_cols", "REFERENCED_COLUMN_NAME"),
            ],
            from_=all_four,
            where=self._where(
                self._equals(
                    self._column("owner", "cons"), Parameter(self, str(schema).upper())
                ),
                self._equals(
                    self._column("table_name", "cons"), Parameter(self, str(table_name).upper())
                ),
                self._equals(
                    self._column("constraint_type", "cons"),
                    Parameter(self, "R", inline=True),
                ),
            ),
            order_by=OrderByClause(
                self,
                [self._column("constraint_name", "cons"), self._column("position", "cols")],
            ),
        ).to_sql()

    def format_view_list_query_statement(self, expr: "ViewListQueryStatement") -> Tuple[str, tuple]:
        """Format view list query."""
        from rhosocial.activerecord.backend.expression import (
            OrderByClause, QueryStatement,
        )

        params = expr.get_params()
        schema = params.get("schema") or ""
        include_system = params.get("include_system", False)

        return QueryStatement(
            self,
            select=[
                self._column("view_name", alias="VIEW_NAME"),
                self._column("text_vc", alias="TEXT_VC"),
                self._column("read_only", alias="READ_ONLY"),
            ],
            from_=self._relation("all_views"),
            where=self._where(
                self._owner_predicate(schema, self._column("OWNER"), include_system)
            ),
            order_by=OrderByClause(self, [self._column("view_name")]),
        ).to_sql()

    def format_view_info_query_statement(self, expr: "ViewInfoQueryStatement") -> Tuple[str, tuple]:
        """Format single view information query."""
        from rhosocial.activerecord.backend.expression import (
            Parameter, QueryStatement,
        )

        params = expr.get_params()
        view_name = params.get("view_name", "")
        schema = params.get("schema", "")

        return QueryStatement(
            self,
            select=[
                self._column("view_name", alias="VIEW_NAME"),
                self._column("text_vc", alias="VIEW_DEFINITION"),
                self._column("read_only", alias="READ_ONLY"),
            ],
            from_=self._relation("all_views"),
            where=self._where(
                self._equals(
                    self._column("owner"), Parameter(self, str(schema).upper())
                ),
                self._equals(
                    self._column("view_name"), Parameter(self, str(view_name).upper())
                ),
            ),
        ).to_sql()

    def format_trigger_list_query_statement(
        self, expr: "TriggerListQueryStatement"
    ) -> Tuple[str, tuple]:
        """Format trigger list query."""
        from rhosocial.activerecord.backend.expression import (
            Parameter, OrderByClause, QueryStatement,
        )

        params = expr.get_params()
        schema = params.get("schema") or ""
        table_name = params.get("table_name")

        table_predicate = None
        if table_name:
            table_predicate = self._equals(
                self._column("table_name"), Parameter(self, str(table_name).upper())
            )
        return QueryStatement(
            self,
            select=[
                self._column("trigger_name", alias="TRIGGER_NAME"),
                self._column("trigger_type", alias="TRIGGER_TYPE"),
                self._column("triggering_event", alias="TRIGGERING_EVENT"),
                self._column("table_name", alias="TABLE_NAME"),
                self._column("trigger_body", alias="TRIGGER_BODY"),
            ],
            from_=self._relation("all_triggers"),
            where=self._where(
                self._owner_predicate(schema, self._column("OWNER"), include_system=False),
                table_predicate,
            ),
            order_by=OrderByClause(self, [self._column("trigger_name")]),
        ).to_sql()

    # ------------------------------------------------------------------ #
    # Schema objects: sequences, synonyms, packages
    #
    # Three families core has no object for. They are stated here as trees in
    # the same shape as the table-list read above, so the dialect spells them
    # and no value is ever part of the text.
    # ------------------------------------------------------------------ #

    #: The five positions every sequence read projects, in dictionary order.
    _SEQUENCE_PROJECTION = (
        "sequence_owner", "sequence_name", "min_value", "max_value",
        "increment_by", "cycle_flag", "order_flag", "cache_size", "last_number",
    )

    #: The five positions every synonym read projects.
    _SYNONYM_PROJECTION = (
        "owner", "synonym_name", "table_owner", "table_name", "db_link",
    )

    #: The positions every package read projects. ``created`` is here
    #: because the parser reads it: dropping a projected column would quietly
    #: turn ``created_time`` into ``None`` rather than fail. ``owner`` is here
    #: for the same reason -- a package is an owned object, and a listing that
    #: does not ask for the owner reports an empty one.
    _PACKAGE_PROJECTION = (
        "owner", "object_name", "object_type", "status", "created", "last_ddl_time",
    )

    def format_sequence_list_query_statement(
        self, expr: "OracleSequenceListQueryStatement"
    ) -> Tuple[str, tuple]:
        """The sequences one owner has, in name order."""
        from rhosocial.activerecord.backend.expression import (
            Parameter, OrderByClause, QueryStatement,
        )

        params = expr.get_params()
        owner = params.get("owner") or ""
        return QueryStatement(
            self,
            select=[self._column(c) for c in self._SEQUENCE_PROJECTION],
            from_=self._relation("all_sequences"),
            where=self._where(
                self._equals(self._column("sequence_owner"), Parameter(self, owner))
            ),
            order_by=OrderByClause(self, [self._column("sequence_name")]),
        ).to_sql()

    def format_sequence_info_query_statement(
        self, expr: "OracleSequenceInfoQueryStatement"
    ) -> Tuple[str, tuple]:
        """One sequence, narrowed by name and owner."""
        from rhosocial.activerecord.backend.expression import Parameter, QueryStatement

        params = expr.get_params()
        owner = params.get("owner") or ""
        sequence_name = params.get("sequence_name", "")
        return QueryStatement(
            self,
            select=[self._column(c) for c in self._SEQUENCE_PROJECTION],
            from_=self._relation("all_sequences"),
            where=self._where(
                self._equals(self._column("sequence_name"), Parameter(self, sequence_name)),
                self._equals(self._column("sequence_owner"), Parameter(self, owner)),
            ),
        ).to_sql()

    def format_schema_list_query_statement(
        self, expr: "OracleSchemaListQueryStatement"
    ) -> Tuple[str, tuple]:
        """The schema (owner) names the instance exposes, in name order."""
        from rhosocial.activerecord.backend.expression import (
            OrderByClause, QueryStatement,
        )

        return QueryStatement(
            self,
            select=[self._column("username")],
            from_=self._relation("all_users"),
            order_by=OrderByClause(self, [self._column("username")]),
        ).to_sql()

    def format_synonym_list_query_statement(
        self, expr: "OracleSynonymListQueryStatement"
    ) -> Tuple[str, tuple]:
        """The synonyms one owner has, public ones included when asked for."""
        from rhosocial.activerecord.backend.expression import (
            Parameter, OrderByClause, QueryStatement,
        )

        owner = expr.get_params().get("owner") or ""
        return QueryStatement(
            self,
            select=[self._column(c) for c in self._SYNONYM_PROJECTION],
            from_=self._relation("all_synonyms"),
            where=self._where(
                self._equals(self._column("owner"), Parameter(self, owner))
            ),
            order_by=OrderByClause(self, [self._column("synonym_name")]),
        ).to_sql()

    def format_synonym_info_query_statement(
        self, expr: "OracleSynonymInfoQueryStatement"
    ) -> Tuple[str, tuple]:
        """One synonym, narrowed by name and owner."""
        from rhosocial.activerecord.backend.expression import Parameter, QueryStatement

        params = expr.get_params()
        owner = params.get("owner") or ""
        synonym_name = params.get("synonym_name", "")
        return QueryStatement(
            self,
            select=[self._column(c) for c in self._SYNONYM_PROJECTION],
            from_=self._relation("all_synonyms"),
            where=self._where(
                self._equals(self._column("synonym_name"), Parameter(self, synonym_name)),
                self._equals(self._column("owner"), Parameter(self, owner)),
            ),
        ).to_sql()

    def format_package_list_query_statement(
        self, expr: "OraclePackageListQueryStatement"
    ) -> Tuple[str, tuple]:
        """The PL/SQL package specifications one owner has.

        ``OBJECT_TYPE`` is a fact about what is being asked for rather than
        caller data, so it rides the tree as an inline literal and stops the
        ``PACKAGE BODY`` row for the same name from being counted twice.
        """
        from rhosocial.activerecord.backend.expression import (
            Parameter, OrderByClause, QueryStatement,
        )

        owner = expr.get_params().get("owner") or ""
        return QueryStatement(
            self,
            select=[self._column(c) for c in self._PACKAGE_PROJECTION],
            from_=self._relation("all_objects"),
            where=self._where(
                self._equals(self._column("owner"), Parameter(self, owner)),
                self._equals(
                    self._column("object_type"),
                    Parameter(self, "PACKAGE", inline=True),
                ),
            ),
            order_by=OrderByClause(self, [self._column("object_name")]),
        ).to_sql()

    # ------------------------------------------------------------------ #
    # Partitions -- how a table is physically divided
    #
    # The partition rows and the strategy that produced them live in two
    # views: ``ALL_TAB_PARTITIONS`` has one row per partition, and
    # ``ALL_PART_TABLES`` has one row per table carrying the strategy, the
    # subpartitioning type and the interval expression. Joining them on
    # owner and table name is what turns "a partition exists" into "a RANGE
    # partition of an INTERVAL table exists".
    # ------------------------------------------------------------------ #

    def format_table_state_query_statement(
        self, expr: "OracleTableStateQueryStatement"
    ) -> Tuple[str, tuple]:
        """One table's physical facts, plus its comment.

        The kind and storage settings live in ``ALL_TABLES``; the comment is
        a second view joined on the owner and table name. ``LEFT`` keeps a
        table whose comment nobody set -- a missing comment is not a missing
        table.
        """
        from rhosocial.activerecord.backend.expression import (
            JoinClause, JoinType, Parameter, QueryStatement,
        )

        params = expr.get_params()
        table_name = params.get("table_name", "")
        schema = params.get("schema", "")

        comment_join = JoinClause(
            self,
            left_table=self._relation("all_tables", "t"),
            right_table=self._relation("all_tab_comments", "c"),
            join_type=JoinType.LEFT,
            condition=self._all_of(
                self._equals(
                    self._column("table_name", "t"), self._column("table_name", "c")
                ),
                self._equals(self._column("owner", "t"), self._column("owner", "c")),
            ),
        )

        return QueryStatement(
            self,
            select=[
                self._column("owner", "t", "OWNER"),
                self._column("table_name", "t", "TABLE_NAME"),
                self._column("temporary", "t", "TEMPORARY"),
                self._column("tablespace_name", "t", "TABLESPACE_NAME"),
                self._column("compression", "t", "COMPRESSION"),
                self._column("compress_for", "t", "COMPRESS_FOR"),
                self._column("iot_type", "t", "IOT_TYPE"),
                self._column("logging", "t", "LOGGING"),
                self._column("comments", "c", "COMMENTS"),
            ],
            from_=comment_join,
            where=self._where(
                self._equals(
                    self._column("owner", "t"),
                    Parameter(self, str(schema).upper()),
                ),
                self._equals(
                    self._column("table_name", "t"),
                    Parameter(self, str(table_name).upper()),
                ),
            ),
        ).to_sql()

    def format_index_state_query_statement(
        self, expr: "OracleIndexStateQueryStatement"
    ) -> Tuple[str, tuple]:
        """Every index on one table, with the constraint that backs it.

        ``ALL_INDEXES`` names the global status and visibility; the backing
        constraint comes from ``ALL_CONSTRAINTS`` joined on the shared owner
        and index name. The join is ``LEFT`` because an ordinary index backs
        no constraint, and the rows are grouped by the parser rather than
        here: one index may be named by more than one constraint row.
        """
        from rhosocial.activerecord.backend.expression import (
            JoinClause, JoinType, Parameter, OrderByClause, QueryStatement,
        )

        params = expr.get_params()
        table_name = params.get("table_name", "")
        schema = params.get("schema", "")

        with_constraint = JoinClause(
            self,
            left_table=self._relation("all_indexes", "i"),
            right_table=self._relation("all_constraints", "cons"),
            join_type=JoinType.LEFT,
            condition=self._all_of(
                self._equals(
                    self._column("index_name", "cons"), self._column("index_name", "i")
                ),
                self._equals(
                    self._column("owner", "cons"), self._column("owner", "i")
                ),
            ),
        )

        return QueryStatement(
            self,
            select=[
                self._column("owner", "i", "OWNER"),
                self._column("table_name", "i", "TABLE_NAME"),
                self._column("index_name", "i", "INDEX_NAME"),
                self._column("uniqueness", "i", "UNIQUENESS"),
                self._column("index_type", "i", "INDEX_TYPE"),
                self._column("status", "i", "STATUS"),
                self._column("visibility", "i", "VISIBILITY"),
                self._column("constraint_name", "cons", "CONSTRAINT_NAME"),
            ],
            from_=with_constraint,
            where=self._where(
                self._equals(
                    self._column("owner", "i"),
                    Parameter(self, str(schema).upper()),
                ),
                self._equals(
                    self._column("table_name", "i"),
                    Parameter(self, str(table_name).upper()),
                ),
            ),
            order_by=OrderByClause(self, [self._column("index_name", "i")]),
        ).to_sql()

    def format_partition_list_query_statement(
        self, expr: "OraclePartitionListQueryStatement"
    ) -> Tuple[str, tuple]:
        """The partitions of one table, in declaration order.

        The block size is taken from the tablespace's own ``BLOCK_SIZE``,
        the same read the table listing makes and for the same reason:
        ``BLOCKS`` is the tablespace's unit, not a byte count. A partition
        whose tablespace the session cannot see keeps ``SIZE_BYTES`` null
        rather than an assumed 8 KiB multiplication. Both the block-size
        join and the two statistics columns exist only when ``include_stats``
        asked for them.

        ``ALL_PART_TABLES.INTERVAL`` exists from 11.1 on, so it is projected
        only on a server that has it. The strategy is still answered on
        older servers; only the interval expression is skipped.
        """
        from rhosocial.activerecord.backend.expression import (
            ArithmeticOperation, JoinClause, JoinType, Parameter, OrderByClause,
            QueryStatement,
        )

        params = expr.get_params()
        table_name = params.get("table_name", "")
        schema = params.get("schema", "")
        include_stats = bool(params.get("include_stats", False))

        partitions = JoinClause(
            self,
            left_table=self._relation("all_tab_partitions", "p"),
            right_table=self._relation("all_part_tables", "pt"),
            join_type=JoinType.JOIN,
            condition=self._all_of(
                self._equals(
                    self._column("table_owner", "p"), self._column("owner", "pt")
                ),
                self._equals(
                    self._column("table_name", "p"), self._column("table_name", "pt")
                ),
            ),
        )
        if include_stats:
            # The block size is only needed for SIZE_BYTES, and it is the
            # tablespace's own unit rather than an assumed 8 KiB. When stats
            # were not asked for the join is skipped entirely: reading
            # NUM_ROWS is itself a statistics query.
            with_block_size = JoinClause(
                self,
                left_table=partitions,
                right_table=self._relation("user_tablespaces", "ts"),
                join_type=JoinType.LEFT,
                condition=self._equals(
                    self._column("tablespace_name", "p"),
                    self._column("tablespace_name", "ts"),
                ),
            )
        else:
            with_block_size = partitions

        projection = [
            self._column("table_owner", "p", "OWNER"),
            self._column("table_name", "p", "TABLE_NAME"),
            self._column("partition_name", "p", "PARTITION_NAME"),
            self._column("partition_position", "p", "PARTITION_POSITION"),
            self._column("high_value", "p", "HIGH_VALUE"),
            self._column("high_value_length", "p", "HIGH_VALUE_LENGTH"),
            self._column("tablespace_name", "p", "TABLESPACE_NAME"),
            self._column("subpartition_count", "p", "SUBPARTITION_COUNT"),
            self._column("partitioning_type", "pt", "PARTITIONING_TYPE"),
            self._column("subpartitioning_type", "pt", "SUBPARTITIONING_TYPE"),
            self._column("partition_count", "pt", "PARTITION_COUNT"),
            self._column("def_subpartition_count", "pt", "DEF_SUBPARTITION_COUNT"),
            self._column("compression", "p", "COMPRESSION"),
            self._column("segment_created", "p", "SEGMENT_CREATED"),
            self._column("read_only", "p", "READ_ONLY"),
        ]
        if include_stats:
            projection.extend(
                [
                    self._column("num_rows", "p", "NUM_ROWS"),
                    ArithmeticOperation(
                        self,
                        "mul",
                        self._column("blocks", "p"),
                        self._column("block_size", "ts"),
                    ).as_("SIZE_BYTES"),
                ]
            )
        if self.version_at_least((11, 1, 0)):
            projection.append(self._column("interval", "pt", "INTERVAL"))

        return QueryStatement(
            self,
            select=projection,
            from_=with_block_size,
            where=self._where(
                self._equals(
                    self._column("table_owner", "p"),
                    Parameter(self, str(schema).upper()),
                ),
                self._equals(
                    self._column("table_name", "p"),
                    Parameter(self, str(table_name).upper()),
                ),
            ),
            order_by=OrderByClause(self, [self._column("partition_position", "p")]),
        ).to_sql()

    # ------------------------------------------------------------------ #
    # Standalone procedures and functions
    #
    # A routine is three facts in three views: its properties in
    # ``ALL_PROCEDURES``, its compile state in ``ALL_OBJECTS``, and its
    # signature in ``ALL_ARGUMENTS``. Filtering ``PROCEDURE_NAME`` to null
    # keeps packaged subprograms out -- they belong to their package -- and a
    # ``LEFT`` join keeps a routine with no arguments, which
    # ``ALL_ARGUMENTS`` omits from 12.1.0.2 on.
    # ------------------------------------------------------------------ #

    def _routine_query(self, expr: "OracleRoutineListQueryStatement", table_name: Optional[str]):
        """The one statement shape behind the procedures and functions reads.

        Both families ask the same three-relation question; only the
        ``OBJECT_TYPE`` literal and the optional name narrowing differ. The
        kind is a fact about what is being asked for, so it rides the tree
        as an inline literal and never as a bind value.
        """
        from rhosocial.activerecord.backend.expression import (
            IsNullPredicate, JoinClause, JoinType, Parameter, OrderByClause,
            QueryStatement,
        )

        params = expr.get_params()
        owner = params.get("owner") or ""
        routine_kind = str(params.get("routine_kind") or "").upper()

        with_object = JoinClause(
            self,
            left_table=self._relation("all_procedures", "p"),
            right_table=self._relation("all_objects", "o"),
            join_type=JoinType.JOIN,
            condition=self._all_of(
                self._equals(
                    self._column("object_id", "p"), self._column("object_id", "o")
                ),
                self._equals(self._column("owner", "p"), self._column("owner", "o")),
            ),
        )
        with_arguments = JoinClause(
            self,
            left_table=with_object,
            right_table=self._relation("all_arguments", "a"),
            join_type=JoinType.LEFT,
            condition=self._all_of(
                self._equals(self._column("owner", "p"), self._column("owner", "a")),
                self._equals(
                    self._column("object_id", "p"), self._column("object_id", "a")
                ),
                IsNullPredicate(self, self._column("package_name", "a")),
            ),
        )

        projections = [
            self._column("owner", "p", "OWNER"),
            self._column("object_name", "p", "OBJECT_NAME"),
            self._column("object_type", "p", "OBJECT_TYPE"),
            self._column("object_id", "p", "OBJECT_ID"),
            self._column("subprogram_id", "p", "SUBPROGRAM_ID"),
            self._column("overload", "p", "OVERLOAD"),
            self._column("aggregate", "p", "AGGREGATE"),
            self._column("pipelined", "p", "PIPELINED"),
            self._column("parallel", "p", "PARALLEL"),
            self._column("interface", "p", "INTERFACE"),
            self._column("deterministic", "p", "DETERMINISTIC"),
            self._column("authid", "p", "AUTHID"),
            self._column("result_cache", "p", "RESULT_CACHE"),
            self._column("impltypename", "p", "IMPL_TYPE_NAME"),
            self._column("polymorphic", "p", "POLYMORPHIC"),
            self._column("status", "o", "STATUS"),
            self._column("created", "o", "CREATED"),
            self._column("last_ddl_time", "o", "LAST_DDL_TIME"),
            self._column("position", "a", "POSITION"),
            self._column("data_level", "a", "DATA_LEVEL"),
            self._column("argument_name", "a", "ARGUMENT_NAME"),
            self._column("data_type", "a", "DATA_TYPE"),
            self._column("in_out", "a", "IN_OUT"),
            self._column("defaulted", "a", "DEFAULTED"),
            self._column("default_value", "a", "DEFAULT_VALUE"),
            self._column("type_owner", "a", "TYPE_OWNER"),
            self._column("type_name", "a", "TYPE_NAME"),
            self._column("data_precision", "a", "DATA_PRECISION"),
            self._column("data_scale", "a", "DATA_SCALE"),
            self._column("char_length", "a", "CHAR_LENGTH"),
        ]

        name_predicate = None
        if table_name:
            name_predicate = self._equals(
                self._column("object_name", "p"),
                Parameter(self, str(table_name).upper()),
            )

        return QueryStatement(
            self,
            select=projections,
            from_=with_arguments,
            where=self._where(
                self._equals(self._column("owner", "p"), Parameter(self, owner)),
                self._equals(
                    self._column("object_type", "p"),
                    Parameter(self, routine_kind, inline=True),
                ),
                IsNullPredicate(self, self._column("procedure_name", "p")),
                name_predicate,
            ),
            order_by=OrderByClause(
                self,
                [
                    self._column("object_name", "p"),
                    self._column("subprogram_id", "p"),
                    self._column("position", "a"),
                ],
            ),
        ).to_sql()

    def format_routine_list_query_statement(
        self, expr: "OracleRoutineListQueryStatement"
    ) -> Tuple[str, tuple]:
        """The standalone procedures or functions one owner has.

        See :meth:`_routine_query` for the three-relation shape. This method
        is the family entry point the dispatch resolves, so the statement
        class names it rather than an internal helper.
        """
        return self._routine_query(expr, None)

    # ------------------------------------------------------------------ #
    # Constraints -- the declaration, beside the index and foreign-key
    # families rather than in place of them
    # ------------------------------------------------------------------ #

    def format_constraint_list_query_statement(
        self, expr: "OracleConstraintListQueryStatement"
    ) -> Tuple[str, tuple]:
        """The constraints of one table, in name and column order.

        The declaration is one row in ``ALL_CONSTRAINTS``; the columns are
        rows in ``ALL_CONS_COLUMNS``. They are joined on the constraint name
        *and* the owner, because a same-named constraint in another schema
        must not contribute a column. The join is a ``LEFT`` one: a check
        constraint normally names no column, and dropping it for that would
        make a table's check constraints invisible.

        ``SEARCH_CONDITION`` is a ``LONG`` column, so it is projected but
        never compared, grouped or ordered in SQL: its text answers the
        check constraint, and the parser reads it as the value it is.
        """
        from rhosocial.activerecord.backend.expression import (
            JoinClause, JoinType, Parameter, OrderByClause, QueryStatement,
        )

        params = expr.get_params()
        table_name = params.get("table_name", "")
        schema = params.get("schema", "")

        constraint_columns = JoinClause(
            self,
            left_table=self._relation("all_constraints", "cons"),
            right_table=self._relation("all_cons_columns", "cols"),
            join_type=JoinType.LEFT,
            condition=self._all_of(
                self._equals(
                    self._column("constraint_name", "cons"),
                    self._column("constraint_name", "cols"),
                ),
                self._equals(
                    self._column("owner", "cons"), self._column("owner", "cols")
                ),
            ),
        )

        return QueryStatement(
            self,
            select=[
                self._column("owner", "cons", "OWNER"),
                self._column("table_name", "cons", "TABLE_NAME"),
                self._column("constraint_name", "cons", "CONSTRAINT_NAME"),
                self._column("constraint_type", "cons", "CONSTRAINT_TYPE"),
                self._column("status", "cons", "STATUS"),
                self._column("validated", "cons", "VALIDATED"),
                self._column("generated", "cons", "GENERATED"),
                self._column("deferrable", "cons", "DEFERRABLE"),
                self._column("deferred", "cons", "DEFERRED"),
                self._column("rely", "cons", "RELY"),
                self._column("bad", "cons", "BAD"),
                self._column("search_condition", "cons", "SEARCH_CONDITION"),
                self._column("index_name", "cons", "INDEX_NAME"),
                self._column("r_owner", "cons", "REFERENCED_OWNER"),
                self._column(
                    "r_constraint_name", "cons", "REFERENCED_CONSTRAINT_NAME"
                ),
                self._column("delete_rule", "cons", "DELETE_RULE"),
                self._column("last_change", "cons", "LAST_CHANGE"),
                self._column("invalid", "cons", "INVALID"),
                self._column("view_related", "cons", "VIEW_RELATED"),
                self._column("column_name", "cols", "COLUMN_NAME"),
                self._column("position", "cols", "COLUMN_POSITION"),
            ],
            from_=constraint_columns,
            where=self._where(
                self._equals(
                    self._column("owner", "cons"),
                    Parameter(self, str(schema).upper()),
                ),
                self._equals(
                    self._column("table_name", "cons"),
                    Parameter(self, str(table_name).upper()),
                ),
            ),
            order_by=OrderByClause(
                self,
                [
                    self._column("constraint_name", "cons"),
                    self._column("position", "cols"),
                ],
            ),
        ).to_sql()

    # ------------------------------------------------------------------ #
    # Object existence -- one named object, answered from the catalogue
    # that keys it. These are the questions ``item_exists`` asks; the
    # result is only "a row came back or not", so the projection stays the
    # object's own name column and carries no metadata.
    # ------------------------------------------------------------------ #

    def format_table_exists_query_statement(
        self, expr: "OracleTableExistsQueryStatement"
    ) -> Tuple[str, tuple]:
        """Whether ``ALL_TABLES`` names this table under this owner."""
        from rhosocial.activerecord.backend.expression import Parameter, QueryStatement

        params = expr.get_params()
        table_name = str(params.get("table_name", "")).upper()
        schema = str(params.get("schema", "")).upper()
        return QueryStatement(
            self,
            select=[self._column("table_name")],
            from_=self._relation("all_tables"),
            where=self._where(
                self._equals(self._column("owner"), Parameter(self, schema)),
                self._equals(self._column("table_name"), Parameter(self, table_name)),
            ),
        ).to_sql()

    def format_index_exists_query_statement(
        self, expr: "OracleIndexExistsQueryStatement"
    ) -> Tuple[str, tuple]:
        """Whether ``ALL_INDEXES`` names this index under this owner."""
        from rhosocial.activerecord.backend.expression import Parameter, QueryStatement

        params = expr.get_params()
        index_name = str(params.get("index_name", "")).upper()
        owner = str(params.get("owner", "")).upper()
        return QueryStatement(
            self,
            select=[self._column("index_name")],
            from_=self._relation("all_indexes"),
            where=self._where(
                self._equals(self._column("owner"), Parameter(self, owner)),
                self._equals(self._column("index_name"), Parameter(self, index_name)),
            ),
        ).to_sql()

    def format_tablespace_exists_query_statement(
        self, expr: "OracleTablespaceExistsQueryStatement"
    ) -> Tuple[str, tuple]:
        """Whether ``USER_TABLESPACES`` names this tablespace.

        ``USER_TABLESPACES`` carries no owner column, so the name is the
        whole question.
        """
        from rhosocial.activerecord.backend.expression import Parameter, QueryStatement

        tablespace_name = str(expr.get_params().get("tablespace_name", "")).upper()
        return QueryStatement(
            self,
            select=[self._column("tablespace_name")],
            from_=self._relation("user_tablespaces"),
            where=self._where(
                self._equals(
                    self._column("tablespace_name"),
                    Parameter(self, tablespace_name),
                )
            ),
        ).to_sql()

    def format_domain_exists_query_statement(
        self, expr: "OracleDomainExistsQueryStatement"
    ) -> Tuple[str, tuple]:
        """Whether ``ALL_DOMAINS`` names this domain under this owner."""
        from rhosocial.activerecord.backend.expression import Parameter, QueryStatement

        params = expr.get_params()
        domain_name = str(params.get("domain_name", "")).upper()
        owner = str(params.get("owner", "")).upper()
        return QueryStatement(
            self,
            select=[self._column("name")],
            from_=self._relation("all_domains"),
            where=self._where(
                self._equals(self._column("owner"), Parameter(self, owner)),
                self._equals(self._column("name"), Parameter(self, domain_name)),
            ),
        ).to_sql()

    # ------------------------------------------------------------------ #
    # Types -- object types, nested tables and VARRAYs
    #
    # Oracle keeps the two halves in two views: object types in ALL_TYPES
    # with their attributes in ALL_TYPE_ATTRS, named collections (nested
    # tables and VARRAYs) in ALL_COLL_TYPES. A collection type may also be
    # present in ALL_TYPES, so the object side subtracts the collection
    # names -- one type must not be reported twice. The compile status and
    # timestamps come from ALL_OBJECTS on both sides.
    # ------------------------------------------------------------------ #

    def _collection_type_names(self, owner: str):
        """A subquery of the collection type names one owner has.

        Used by the object side of the type listing to subtract the
        collections: a nested table is a type and a collection at once,
        and reporting it on both sides of the ``UNION ALL`` would count
        it twice. The owner travels as a bind, so the subtraction is
        narrowed by the same schema as the outer read.
        """
        from rhosocial.activerecord.backend.expression import (
            Parameter, QueryStatement, Subquery,
        )

        return Subquery(
            self,
            QueryStatement(
                self,
                select=[self._column("type_name", "c")],
                from_=self._relation("all_coll_types", "c"),
                where=self._where(
                    self._equals(self._column("owner", "c"), Parameter(self, owner))
                ),
            ),
        )

    def format_type_list_query_statement(
        self, expr: "OracleTypeListQueryStatement"
    ) -> Tuple[str, tuple]:
        """The named types one owner has, object types and collections alike.

        The object side projects the object-type facts and the attribute
        rows; the collection side projects the collection facts and carries
        no attributes. Every side names the same aliases in the same order,
        which is what makes the compound query legal and the outer projection
        able to address them by name.
        """
        from rhosocial.activerecord.backend.expression import (
            InPredicate, JoinClause, JoinType, Parameter, LogicalPredicate,
            OrderByClause, QueryStatement, SetOperation, Subquery,
        )
        from rhosocial.activerecord.backend.expression.sources import (
            SetOperationKind,
        )
        from rhosocial.activerecord.backend.expression.types import (
            DecimalType, VarCharType,
        )

        params = expr.get_params()
        owner = params.get("owner") or ""

        with_object = JoinClause(
            self,
            left_table=self._relation("all_types", "t"),
            right_table=self._relation("all_objects", "o"),
            join_type=JoinType.LEFT,
            condition=self._all_of(
                self._equals(self._column("owner", "t"), self._column("owner", "o")),
                self._equals(
                    self._column("type_name", "t"), self._column("object_name", "o")
                ),
                self._equals(
                    self._column("object_type", "o"),
                    Parameter(self, "TYPE", inline=True),
                ),
            ),
        )
        with_attributes = JoinClause(
            self,
            left_table=with_object,
            right_table=self._relation("all_type_attrs", "a"),
            join_type=JoinType.LEFT,
            condition=self._all_of(
                self._equals(self._column("owner", "t"), self._column("owner", "a")),
                self._equals(
                    self._column("type_name", "t"), self._column("type_name", "a")
                ),
            ),
        )

        object_side = (
            [
                self._column("owner", "t", "OWNER"),
                self._column("type_name", "t", "TYPE_NAME"),
                self._column("typecode", "t", "TYPECODE"),
                self._column("attributes", "t", "ATTRIBUTES"),
                self._column("methods", "t", "METHODS"),
                self._column("predefined", "t", "PREDEFINED"),
                self._column("incomplete", "t", "INCOMPLETE"),
                self._column("final", "t", "FINAL"),
                self._column("instantiable", "t", "INSTANTIABLE"),
                self._column("supertype_owner", "t", "SUPERTYPE_OWNER"),
                self._column("supertype_name", "t", "SUPERTYPE_NAME"),
                self._constant(None, "COLL_TYPE", VarCharType(self, 128)),
                self._constant(None, "ELEM_TYPE_MOD", VarCharType(self, 7)),
                self._constant(None, "ELEM_TYPE_OWNER", VarCharType(self, 128)),
                self._constant(None, "ELEM_TYPE_NAME", VarCharType(self, 128)),
                self._constant(None, "ELEM_LENGTH", DecimalType(self)),
                self._constant(None, "ELEM_PRECISION", DecimalType(self)),
                self._constant(None, "ELEM_SCALE", DecimalType(self)),
                self._constant(None, "ELEM_CHARSET", VarCharType(self, 44)),
                self._constant(None, "UPPER_BOUND", DecimalType(self)),
                self._column("status", "o", "STATUS"),
                self._column("created", "o", "CREATED"),
                self._column("last_ddl_time", "o", "LAST_DDL_TIME"),
                self._column("attr_name", "a", "ATTR_NAME"),
                self._column("attr_type_mod", "a", "ATTR_TYPE_MOD"),
                self._column("attr_type_owner", "a", "ATTR_TYPE_OWNER"),
                self._column("attr_type_name", "a", "ATTR_TYPE_NAME"),
                self._column("length", "a", "ATTR_LENGTH"),
                self._column("precision", "a", "ATTR_PRECISION"),
                self._column("scale", "a", "ATTR_SCALE"),
                self._column("character_set_name", "a", "ATTR_CHARSET"),
                self._column("attr_no", "a", "ATTR_NO"),
                self._column("inherited", "a", "ATTR_INHERITED"),
                self._column("char_used", "a", "ATTR_CHAR_USED"),
            ],
            with_attributes,
            self._where(
                self._equals(self._column("owner", "t"), Parameter(self, owner)),
                LogicalPredicate(
                    self,
                    "NOT",
                    InPredicate(
                        self,
                        self._column("type_name", "t"),
                        self._collection_type_names(owner),
                    ),
                ),
            ),
        )

        collection_object = JoinClause(
            self,
            left_table=self._relation("all_coll_types", "c"),
            right_table=self._relation("all_objects", "o"),
            join_type=JoinType.LEFT,
            condition=self._all_of(
                self._equals(self._column("owner", "c"), self._column("owner", "o")),
                self._equals(
                    self._column("type_name", "c"), self._column("object_name", "o")
                ),
                self._equals(
                    self._column("object_type", "o"),
                    Parameter(self, "TYPE", inline=True),
                ),
            ),
        )

        collection_side = (
            [
                self._column("owner", "c", "OWNER"),
                self._column("type_name", "c", "TYPE_NAME"),
                self._constant("COLLECTION", "TYPECODE", VarCharType(self, 128)),
                self._constant(None, "ATTRIBUTES", DecimalType(self)),
                self._constant(None, "METHODS", DecimalType(self)),
                self._constant("NO", "PREDEFINED", VarCharType(self, 3)),
                self._constant(None, "INCOMPLETE", VarCharType(self, 3)),
                self._constant(None, "FINAL", VarCharType(self, 3)),
                self._constant(None, "INSTANTIABLE", VarCharType(self, 3)),
                self._constant(None, "SUPERTYPE_OWNER", VarCharType(self, 128)),
                self._constant(None, "SUPERTYPE_NAME", VarCharType(self, 128)),
                self._column("coll_type", "c", "COLL_TYPE"),
                self._column("elem_type_mod", "c", "ELEM_TYPE_MOD"),
                self._column("elem_type_owner", "c", "ELEM_TYPE_OWNER"),
                self._column("elem_type_name", "c", "ELEM_TYPE_NAME"),
                self._column("length", "c", "ELEM_LENGTH"),
                self._column("precision", "c", "ELEM_PRECISION"),
                self._column("scale", "c", "ELEM_SCALE"),
                self._column("character_set_name", "c", "ELEM_CHARSET"),
                self._column("upper_bound", "c", "UPPER_BOUND"),
                self._column("status", "o", "STATUS"),
                self._column("created", "o", "CREATED"),
                self._column("last_ddl_time", "o", "LAST_DDL_TIME"),
                self._constant(None, "ATTR_NAME", VarCharType(self, 128)),
                self._constant(None, "ATTR_TYPE_MOD", VarCharType(self, 7)),
                self._constant(None, "ATTR_TYPE_OWNER", VarCharType(self, 128)),
                self._constant(None, "ATTR_TYPE_NAME", VarCharType(self, 128)),
                self._constant(None, "ATTR_LENGTH", DecimalType(self)),
                self._constant(None, "ATTR_PRECISION", DecimalType(self)),
                self._constant(None, "ATTR_SCALE", DecimalType(self)),
                self._constant(None, "ATTR_CHARSET", VarCharType(self, 44)),
                self._constant(None, "ATTR_NO", DecimalType(self)),
                self._constant(None, "ATTR_INHERITED", VarCharType(self, 3)),
                self._constant(None, "ATTR_CHAR_USED", VarCharType(self, 1)),
            ],
            collection_object,
            self._where(
                self._equals(self._column("owner", "c"), Parameter(self, owner))
            ),
        )

        object_query = QueryStatement(
            self,
            select=object_side[0],
            from_=object_side[1],
            where=object_side[2],
        )
        collection_query = QueryStatement(
            self,
            select=collection_side[0],
            from_=collection_side[1],
            where=collection_side[2],
        )
        compound = SetOperation(
            self,
            op=SetOperationKind.UNION_ALL,
            left=object_query,
            right=collection_query,
        )

        projected_aliases = (
            "OWNER", "TYPE_NAME", "TYPECODE", "ATTRIBUTES", "METHODS",
            "PREDEFINED", "INCOMPLETE", "FINAL", "INSTANTIABLE",
            "SUPERTYPE_OWNER", "SUPERTYPE_NAME", "COLL_TYPE", "ELEM_TYPE_MOD",
            "ELEM_TYPE_OWNER", "ELEM_TYPE_NAME", "ELEM_LENGTH",
            "ELEM_PRECISION", "ELEM_SCALE", "ELEM_CHARSET", "UPPER_BOUND",
            "STATUS", "CREATED", "LAST_DDL_TIME", "ATTR_NAME",
            "ATTR_TYPE_MOD", "ATTR_TYPE_OWNER", "ATTR_TYPE_NAME", "ATTR_LENGTH",
            "ATTR_PRECISION", "ATTR_SCALE", "ATTR_CHARSET", "ATTR_NO",
            "ATTR_INHERITED", "ATTR_CHAR_USED",
        )
        return QueryStatement(
            self,
            select=[self._column(alias) for alias in projected_aliases],
            from_=Subquery(self, compound, alias="TYPE_LIST"),
            order_by=OrderByClause(
                self,
                [self._column("TYPE_NAME"), self._column("ATTR_NO")],
            ),
        ).to_sql()
