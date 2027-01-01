# src/rhosocial/activerecord/backend/impl/oracle/dialect.py
"""Oracle backend SQL dialect implementation.

Assembles the full Oracle dialect surface by composing generic mixins
(provided by the core framework) together with Oracle-specific mixins
that override version-gated capability checks and syntax formatters.
"""

from typing import Any, Optional, Tuple, TYPE_CHECKING

from rhosocial.activerecord.backend.dialect.base import SQLDialectBase
from rhosocial.activerecord.backend.dialect.mixins import (
    SQLXMLMixin,
    CollationMixin,
    CTEMixin,
    WindowFunctionMixin,
    JSONMixin,
    # Named objects: each *NameMixin turns one catalogue object into SQL
    # through its format_<kind>_object, and each inherits NamespaceMixin, so
    # each must precede it. RelationSourceMixin formats the FROM side.
    RelationSourceMixin,
    TableObjectMixin,
    ViewObjectMixin,
    MaterializedViewObjectMixin,
    ForeignTableObjectMixin,
    IndexObjectMixin,
    SequenceObjectMixin,
    TriggerObjectMixin,
    RoutineObjectMixin,
    TypeObjectMixin,
    SynonymObjectMixin,
    SchemaNameMixin,
    DatabaseNameMixin,
    PropertyGraphNameMixin,
    NamespaceMixin,
    ArrayMixin,
    ExplainMixin,
    GraphMixin,
    GraphTableMixin,
    MergeMixin,
    TemporalTableMixin,
    UpsertMixin,
    LateralJoinMixin,
    JoinMixin,
    SetOperationMixin,
    TransactionControlMixin,
    TruncateMixin,
    ViewMixin,
    SchemaMixin,
    IndexMixin,
    SequenceMixin,
    TableMixin,
    ConstraintMixin,
    IntrospectionMixin,
    DDLColumnMixin,
    ColumnAttributeMixin,
    # Column mechanisms: the parameterised identity clause and the bare
    # AUTO_INCREMENT marker. Oracle declares the probes in
    # OracleFeaturesMixin, which precedes these generic formatters.
    IdentityColumnMixin,
    AutoIncrementColumnMixin,
    PredicateMixin,
    ExpressionMixin,
    DateTimeMixin,
    DQLMixin,
    DMLMixin,
    PartitionMixin,
    SubpartitionMaintenanceMixin,
    PivotMixin,
    UserDefinedTypeMixin,
    # TRIM/LPAD/RPAD are nodes with default formatters, and Oracle spells all
    # three natively -- ``TRIM([LEADING|TRAILING|BOTH] [chars] FROM s)``
    # (sqlrf/TRIM.html) and ``LPAD``/``RPAD(s, n, padstr)`` (sqlrf/LPAD.html,
    # sqlrf/RPAD.html) -- so the shared defaults are the answer and no override
    # is needed. REPEAT is deliberately absent: Oracle has no such function
    # (ORA-00904, live-verified 2026-10-09), so ``format_repeat_expression``
    # stays refused here rather than emitting SQL the server rejects.
    LpadMixin,
    RpadMixin,
    TrimMixin,
)
from .mixins.dql import OracleDQLMixin
from .mixins import (
    OracleAnalyzeMixin,
    OracleCollationMixin,
    OracleColumnTypeMixin,
    OracleCommentMixin,
    OracleConstraintMixin,
    OracleConstraintStateMixin,
    OracleDatabaseAssignedColumnMixin,
    OracleDatabaseLinkMixin,
    OracleDateTimeMixin,
    OracleDDLColumnMixin,
    OracleDMLOperationMixin,
    OracleExpressionMixin,
    OracleFeaturesMixin,
    OracleFlashbackMixin,
    OracleFunctionFormatMixin,
    OracleHierarchicalMixin,
    OracleHintMixin,
    OracleIndexMixin,
    OracleIntrospectionMixin,
    OracleJSONFunctionMixin,
    OracleLockingMixin,
    OracleModifyColumnMixin,
    OracleMaterializedViewMixin,
    OracleOptimizerHintMixin,
    OraclePaginationMixin,
    OraclePartitionMixin,
    OraclePartitionMaintenanceMixin,
    OraclePartitionSelectionMixin,
    OraclePivotMixin,
    OracleNamespaceMixin,
    OracleRoutineMixin,
    OracleSchemaMixin,
    OracleSequenceMixin,
    OracleSetOperationMixin,
    OracleSpatialMixin,
    OracleSynonymMixin,
    OracleTableMixin,
    OracleTransactionMixin,
    OracleTriggerMixin,
    OracleTruncateMixin,
    OracleTypeSupportMixin,
    OracleLiteralValueMixin,
    OracleTypeDDLMixin,
    OracleVectorMixin,
    OracleViewMixin,
    OracleExplainMixin,
)
from .suggestion import (
    OracleBatchLimitsSuggestionMixin,
    OracleColumnReorderSuggestionMixin,
    OracleCreateTableLayoutSuggestionMixin,
    OracleCreateTableSuggestionMixin,
    OracleAlterAddColumnSuggestionMixin,
    OracleAlterDropColumnSuggestionMixin,
    OracleAlterModifyColumnSuggestionMixin,
    OracleAlterRenameColumnSuggestionMixin,
    OracleAlterReorderColumnSuggestionMixin,
    OracleAlterAddConstraintSuggestionMixin,
    OracleAlterAddPrimaryKeySuggestionMixin,
    OracleAlterDropConstraintSuggestionMixin,
    OracleAlterDropPrimaryKeySuggestionMixin,
    OracleAlterRenameConstraintSuggestionMixin,
    OracleAlterCommentSuggestionMixin,
    OracleAlterAddIndexSuggestionMixin,
    OracleAlterDropIndexSuggestionMixin,
    OracleAlterRenameIndexSuggestionMixin,
    OracleAlterPartitionSuggestionMixin,
    OracleAlterRenameTableSuggestionMixin,
    OracleAlterAlterSequenceSuggestionMixin,
    OracleAlterCreateSequenceSuggestionMixin,
    OracleAlterDropSequenceSuggestionMixin,
    OracleAlterTableOptionsSuggestionMixin,
    OracleStringConcatenationSuggestionMixin,
    OracleIndexSuggestionMixin,
    OracleDataTypeSuggestionsMixin,
    OracleDMLReturningSuggestionMixin,
    OracleDropTableSuggestionMixin,
    OracleGeneratedKeySuggestionMixin,
    OraclePartitionAddSuggestionMixin,
    OraclePartitionAnalyzeSuggestionMixin,
    OraclePartitionAttachSuggestionMixin,
    OraclePartitionBuildSuggestionMixin,
    OraclePartitionCheckSuggestionMixin,
    OraclePartitionCoalesceSuggestionMixin,
    OraclePartitionDetachSuggestionMixin,
    OraclePartitionDropSuggestionMixin,
    OraclePartitionExchangeSuggestionMixin,
    OraclePartitionMergeSuggestionMixin,
    OraclePartitionMoveSuggestionMixin,
    OraclePartitionOptimizeSuggestionMixin,
    OraclePartitionRebuildSuggestionMixin,
    OraclePartitionRemovePartitioningSuggestionMixin,
    OraclePartitionRepairSuggestionMixin,
    OraclePartitionRetentionSuggestionMixin,
    OraclePartitionSchemeChangeSuggestionMixin,
    OraclePartitionSplitSuggestionMixin,
    OraclePartitionTableDropSuggestionMixin,
    OraclePartitionTruncateSuggestionMixin,
    OracleTableConstraintChangeSuggestionMixin,
    OracleTableIndexChangeSuggestionMixin,
    OracleTableReshapeSuggestionMixin,
    OracleUpsertSuggestionMixin,
)
from .reserved_words import ORACLE_RESERVED_WORDS
from .show import OracleShowDialectMixin

if TYPE_CHECKING:
    from rhosocial.activerecord.backend.expression.bases import BaseExpression
    from rhosocial.activerecord.backend.expression.functions import ExistsPredicate


class OracleDialect(
    # Backend suggestions first: no core mixin may shadow their answers.
    OracleCreateTableLayoutSuggestionMixin,
    OracleStringConcatenationSuggestionMixin,
    OracleIndexSuggestionMixin,
    # The four migration change-point suggestions; each echoes the frozen point
    # with its tri-state answer filled in. They reuse the partition nodes below
    # for the one in-place scheme change Oracle can express (HASH coalesce).
    OracleColumnReorderSuggestionMixin,
    OracleTableConstraintChangeSuggestionMixin,
    OracleTableIndexChangeSuggestionMixin,
    OraclePartitionSchemeChangeSuggestionMixin,
    # One mixin per answered partition operation; all inherit the shared
    # base from ._common, so the common base lands last in their C3 merge.
    OracleCreateTableSuggestionMixin,
    OracleDropTableSuggestionMixin,
    OracleAlterAddColumnSuggestionMixin,
    OracleAlterDropColumnSuggestionMixin,
    OracleAlterModifyColumnSuggestionMixin,
    OracleAlterRenameColumnSuggestionMixin,
    OracleAlterReorderColumnSuggestionMixin,
    OracleAlterAddConstraintSuggestionMixin,
    OracleAlterAddPrimaryKeySuggestionMixin,
    OracleAlterDropConstraintSuggestionMixin,
    OracleAlterDropPrimaryKeySuggestionMixin,
    OracleAlterRenameConstraintSuggestionMixin,
    OracleAlterCommentSuggestionMixin,
    OracleAlterAddIndexSuggestionMixin,
    OracleAlterDropIndexSuggestionMixin,
    OracleAlterRenameIndexSuggestionMixin,
    OracleAlterPartitionSuggestionMixin,
    OracleAlterRenameTableSuggestionMixin,
    OracleAlterAlterSequenceSuggestionMixin,
    OracleAlterCreateSequenceSuggestionMixin,
    OracleAlterDropSequenceSuggestionMixin,
    OracleAlterTableOptionsSuggestionMixin,
    OracleTableReshapeSuggestionMixin,
    OraclePartitionAddSuggestionMixin,
    OraclePartitionAnalyzeSuggestionMixin,
    OraclePartitionAttachSuggestionMixin,
    OraclePartitionBuildSuggestionMixin,
    OraclePartitionCheckSuggestionMixin,
    OraclePartitionCoalesceSuggestionMixin,
    OraclePartitionDetachSuggestionMixin,
    OraclePartitionDropSuggestionMixin,
    OraclePartitionExchangeSuggestionMixin,
    OraclePartitionMergeSuggestionMixin,
    OraclePartitionMoveSuggestionMixin,
    OraclePartitionOptimizeSuggestionMixin,
    OraclePartitionRebuildSuggestionMixin,
    OraclePartitionRemovePartitioningSuggestionMixin,
    OraclePartitionRepairSuggestionMixin,
    OraclePartitionRetentionSuggestionMixin,
    OraclePartitionSplitSuggestionMixin,
    OraclePartitionTableDropSuggestionMixin,
    OraclePartitionTruncateSuggestionMixin,
    OracleGeneratedKeySuggestionMixin,
    OracleDMLReturningSuggestionMixin,
    # The universal statement budget: bulk operations are sized from the
    # pre-23ai IN-list ceiling so no operation type can overflow (see the
    # mixin's docstring for the measured bind ceiling).
    OracleBatchLimitsSuggestionMixin,
    # What an INSERT does when the row already exists. Oracle has no conflict
    # clause -- the intent is a separate MERGE statement -- so this answer
    # refuses every table request and sits with the other pure suggestion
    # answers, ahead of every core mixin.
    OracleUpsertSuggestionMixin,
    # The bases below come in bundles: a backend mixin, then the core bundle
    # it stands in for. The backend's answer has to come first -- a mixin
    # placed after the class it overrides never wins -- so a new mixin goes
    # immediately before the core mixin it overrides, and the pairing is read
    # off the list. Two positions sit outside that pairing and are called out
    # where they occur: a mixin that overrides a method ``SQLDialectBase``
    # defines has to precede the base, and a mixin that subclasses a core
    # mixin has to precede it too (C3: a subclass precedes its base).
    # Ahead of SQLDialectBase, unlike every other mixin in this list. Those
    # add methods the base does not have, so their position is a readability
    # choice; this one overrides ``format_literal``, and a mixin placed after
    # the class it overrides never wins. It resolves Oracle's tier-2
    # spellings (HEXTORAW, the INTERVAL literal, the quoted UUID text) and
    # the tier-1 branches Oracle's grammar re-spells or refuses (TO_DATE /
    # TO_TIMESTAMP against the session format, TRUE/FALSE gated on 23ai,
    # the time-of-day refusal), and leaves the base's portable forms and
    # the literal-construction protocol to it.
    OracleLiteralValueMixin,
    SQLDialectBase,
    # ================================================================
    # Oracle-specific overrides – listed BEFORE the generic mixins they
    # override so that MRO resolves to the Oracle version first.
    # ================================================================
    OracleAnalyzeMixin,
    OracleCollationMixin,
    OracleColumnTypeMixin,
    OracleDDLColumnMixin,
    OracleConstraintMixin,
    OracleTypeDDLMixin,
    UserDefinedTypeMixin,
    OracleCommentMixin,
    OracleConstraintStateMixin,
    OracleDatabaseAssignedColumnMixin,
    OracleDatabaseLinkMixin,
    OracleDateTimeMixin,
    OracleDMLOperationMixin,
    OracleExpressionMixin,
    OracleFeaturesMixin,
    OracleFlashbackMixin,
    OracleFunctionFormatMixin,
    OracleHierarchicalMixin,
    OracleHintMixin,
    OracleIndexMixin,
    OracleIntrospectionMixin,
    OracleJSONFunctionMixin,
    OracleLockingMixin,
    OracleModifyColumnMixin,
    OracleMaterializedViewMixin,
    OracleOptimizerHintMixin,
    OraclePaginationMixin,
    OraclePartitionMixin,
    OraclePartitionMaintenanceMixin,
    OraclePartitionSelectionMixin,
    OraclePivotMixin,
    # Qualified-name formatting must resolve before any generic mixin that
    # might format a name, so Oracle's @dblink suffix and its single-level
    # (owner-only) shape both outrank core's two-slot default.
    OracleNamespaceMixin,
    OracleRoutineMixin,
    OracleSchemaMixin,
    # The SHOW-style data dictionary composer: its ``compose_query_*``
    # methods are what ``expression/introspection/show.py`` delegates to, so the mixin has
    # to be composed for those expressions to format at all. It was exported
    # from ``.show`` and documented as composed here, but never listed, which
    # left every ``OracleQuery*Expression`` failing on a missing attribute.
    OracleShowDialectMixin,
    OracleSequenceMixin,
    OracleSetOperationMixin,
    OracleSpatialMixin,
    OracleSynonymMixin,
    OracleTableMixin,
    OracleTransactionMixin,
    OracleTriggerMixin,
    OracleTruncateMixin,
    # Suggested data types: the DDL half of the same answer. Ahead of the
    # mixin that withholds the table (``OracleTypeSupportMixin`` inherits the
    # core default, which raises), so this dialect's answers win.
    OracleDataTypeSuggestionsMixin,
    OracleTypeSupportMixin,
    OracleVectorMixin,
    OracleViewMixin,
    OracleExplainMixin,
    # ================================================================
    # Generic fallback mixins – defaults that Oracle-specific mixins
    # above can override.
    # ================================================================
    SQLXMLMixin,
    CollationMixin,
    CTEMixin,
    WindowFunctionMixin,
    JSONMixin,
    ArrayMixin,
    ExplainMixin,
    GraphMixin,
    MergeMixin,
    TemporalTableMixin,
    UpsertMixin,
    LateralJoinMixin,
    JoinMixin,
    SetOperationMixin,
    # Core's transaction defaults sit here so this dialect inherits the
    # per-level switches it does not override (READ COMMITTED and SERIALIZABLE
    # are True, SNAPSHOT is False) and the collection suggestion derived from
    # them. OracleTransactionMixin above still wins every override.
    TransactionControlMixin,
    TruncateMixin,
    # Named objects. Each *NameMixin turns one catalogue object into SQL
    # through its format_<kind>_object, and each inherits NamespaceMixin, so
    # each must precede it. RelationSourceMixin formats the FROM side. These
    # sit after the Oracle overrides above because OracleNamespaceMixin
    # subclasses TableObjectMixin to add the @dblink suffix and its own
    # format_qualified_name, and a subclass must precede its base.
    RelationSourceMixin,
    TableObjectMixin,
    ViewObjectMixin,
    MaterializedViewObjectMixin,
    ForeignTableObjectMixin,
    IndexObjectMixin,
    SequenceObjectMixin,
    TriggerObjectMixin,
    RoutineObjectMixin,
    TypeObjectMixin,
    SynonymObjectMixin,
    SchemaNameMixin,
    DatabaseNameMixin,
    PropertyGraphNameMixin,
    NamespaceMixin,
    ViewMixin,
    SchemaMixin,
    IndexMixin,
    SequenceMixin,
    TableMixin,
    ConstraintMixin,
    IntrospectionMixin,
    DDLColumnMixin,
    ColumnAttributeMixin,
    IdentityColumnMixin,
    AutoIncrementColumnMixin,
    PredicateMixin,
    ExpressionMixin,
    DateTimeMixin,
    OracleDQLMixin,
    DQLMixin,
    DMLMixin,
    PartitionMixin,
    SubpartitionMaintenanceMixin,
    PivotMixin,
    GraphTableMixin,
    # TRIM/LPAD/RPAD are nodes with default formatters, and Oracle spells all
    # three natively -- ``TRIM([LEADING|TRAILING|BOTH] [chars] FROM s)``
    # (sqlrf/TRIM.html) and ``LPAD``/``RPAD(s, n, padstr)`` (sqlrf/LPAD.html and
    # sqlrf/RPAD.html) -- so the shared defaults are the answer here and no
    # override is needed. REPEAT is deliberately absent: Oracle has no such
    # function (ORA-00904, live-verified 2026-10-09), so
    # ``format_repeat_expression`` stays refused on this backend rather than
    # emitting SQL the server rejects.
    LpadMixin,
    RpadMixin,
    TrimMixin,
):
    """Oracle dialect implementation that adapts to the Oracle version.

    All SQL generation and capability-check logic lives in dedicated
    mixin classes (see ``.mixins`` package). This class is a thin
    composition skeleton that wires them together.

    No protocol appears among the bases. A ``runtime_checkable`` protocol is
    satisfied structurally, so the concrete mixins are what earn the
    ``isinstance`` answers; inheriting a protocol would only add its
    ellipsis-bodied members to the dialect and make ``isinstance`` pass for a
    contract nothing implements.
    """

    __capability_kind__ = "container"

    def __init__(
        self,
        version: Optional[Tuple[int, int, int]] = None,
        *,
        version_full: Optional[Tuple[int, ...]] = None,
        ru_version: Optional[int] = None,
    ):
        """Initialise the dialect with an optional version tuple.

        Args:
            version: ``(major, minor, patch)`` tuple, e.g. ``(23, 4, 0)``.
                When ``None``, the version must be obtained later via
                :meth:`backend.introspect_and_adapt`.
        """
        super().__init__()
        self._reserved_words = ORACLE_RESERVED_WORDS
        self._version_full = self._normalize_version_full(version_full)
        self._ru_version = self._normalize_ru_version(ru_version)
        if version is not None:
            self.version = version

    @staticmethod
    def _normalize_version_full(
        value: Optional[Tuple[int, ...]],
    ) -> Optional[Tuple[int, ...]]:
        if value is None:
            return None
        if isinstance(value, str):
            value = tuple(int(part) for part in value.strip().split(".") if part.strip().isdigit())
        if not isinstance(value, (tuple, list)):
            raise TypeError("version_full must be a tuple or string")
        result = tuple(int(part) for part in value)
        return result or None

    @staticmethod
    def _normalize_ru_version(value: Optional[int]) -> Optional[int]:
        if value is None:
            return None
        if not isinstance(value, int) or isinstance(value, bool):
            raise TypeError("ru_version must be an int")
        return value

    @property
    def version_full(self) -> Optional[Tuple[int, ...]]:
        return self._version_full

    @version_full.setter
    def version_full(self, value: Optional[Tuple[int, ...]]) -> None:
        self._version_full = self._normalize_version_full(value)

    @property
    def ru_version(self) -> Optional[int]:
        if self._ru_version is not None:
            return self._ru_version
        if self._version_full and len(self._version_full) >= 2:
            return self._version_full[1]
        return None

    @ru_version.setter
    def ru_version(self, value: Optional[int]) -> None:
        self._ru_version = self._normalize_ru_version(value)

    def format_identifier(self, identifier: str, need_quote: bool = True) -> str:
        """Format identifier for Oracle with double-quote quoting and uppercasing.

        The single definition of this primitive in this backend. Identifiers
        are quoted and folded to upper case because Oracle folds every unquoted
        identifier to upper case; ``need_quote=False`` returns the identifier
        untouched (with a warning when it is a reserved word), which is what a
        caller asking for a literal-ish name means.

        Qualified names are *not* created here -- ``validate_namespace`` refuses a
        namespace level Oracle cannot express and ``format_qualified_name``
        spells the ones it can, which on OracleDialect is the owner alone; each
        object formats itself through its own ``format_<kind>_object``.
        """
        if not need_quote:
            if self.is_reserved_word(identifier):
                import warnings
                from rhosocial.activerecord.backend.warnings import IdentifierQuotingWarning

                warnings.warn(
                    f"Identifier '{identifier}' is a reserved word in {self.name} "
                    f"and may cause SQL errors without quoting.",
                    IdentifierQuotingWarning,
                    stacklevel=2,
                )
            return identifier
        escaped = identifier.replace('"', '""')
        return f'"{escaped.upper()}"'

    def get_parameter_placeholder(self, position: int = 0) -> str:
        """Return the positional placeholder ``?``.

        OracleBackend.execute() renumbers ``?`` placeholders to
        ``:1, :2, ...`` at execution time.
        """
        return "?"

    def source_alias_separator(self) -> str:
        """The token before a row source's alias: a single space, no ``AS``.

        Oracle allows ``AS`` for a *column* alias and rejects it for a row
        source's: ``FROM emp AS e`` is ``ORA-00933``, and an inline view spelled
        ``FROM (...) AS x`` is ``ORA-00907`` ("missing right parenthesis", which
        is this parser's way of saying the alias form is not recognized). ``AS``
        is optional for columns and forbidden here, so the bare space is the one
        spelling legal in both positions. Every row source in this backend
        formats through this method, which is why the answer lives at this level
        rather than in each formatter.
        """
        return " "

    def format_subquery(self, expr: "BaseExpression") -> Tuple[str, tuple]:
        """Format a parenthesized query, aliased the way a row source is.

        An inline view's alias is a correlation name, so it takes the same
        separator a table alias does (see :meth:`source_alias_separator`) -- on
        Oracle that is a bare space. An inline view also *requires* an alias in
        ``FROM``; a caller that leaves one off gets Oracle's own refusal rather
        than a silently unnameable derived table.
        """
        sql = f"({expr.query_input})"
        if expr.alias:
            sql = f"{sql}{self.source_alias_separator()}" f"{self.format_identifier(expr.alias)}"
        return sql, expr.query_params

    def format_exists_predicate(self, expr: "ExistsPredicate") -> Tuple[str, tuple]:
        """Format a scalar ``EXISTS`` as ``CASE WHEN ... THEN 1 ELSE 0 END``.

        Core's ``exists()`` uses ``ExistsPredicate`` as an aliased scalar select
        expression, which formats as ``SELECT EXISTS (subquery) AS ...`` on
        dialects with a boolean type. Oracle has no boolean scalar and rejects
        EXISTS in a SELECT list (ORA-00936: missing expression), so the aliased
        (scalar) form maps to the portable integer 1/0 form; ``_run_scalar``
        reads it back and ``bool()`` coerces it. An unaliased EXISTS stays a
        plain boolean predicate, preserving its behaviour in WHERE/HAVING
        contexts. This is the same fix SQL Server applies in T-SQL.
        """
        subquery_sql, subquery_params = expr.subquery.to_sql()
        negation = "NOT " if expr.is_not else ""
        exists_clause = f"{negation}EXISTS {subquery_sql}"
        if expr.alias:
            exists_clause = f"CASE WHEN {exists_clause} THEN 1 ELSE 0 END"
        return self._with_predicate_alias(exists_clause, expr), subquery_params

    def get_server_version(self) -> Tuple[int, int, int]:
        """Return the configured Oracle version tuple."""
        return self.version

    def create_schema_differ(self) -> Any:
        """Return the Oracle schema differ for this dialect."""
        from rhosocial.activerecord.backend.impl.oracle.schema.differ import (
            OracleSchemaDiffer,
        )

        return OracleSchemaDiffer()
