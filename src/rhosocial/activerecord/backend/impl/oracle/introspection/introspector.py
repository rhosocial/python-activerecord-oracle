# src/rhosocial/activerecord/backend/impl/oracle/introspection/introspector.py
"""
Oracle concrete introspectors.

Implements AbstractIntrospector and AsyncAbstractIntrospector for Oracle
databases using Oracle data dictionary views for metadata queries.

The introspectors are exposed via ``backend.introspector``.

Architecture:
  - SQL generation: Direct SQL queries to Oracle data dictionary views
  - Query execution: Handled by IntrospectorExecutor
  - Result parsing: parse_* methods in this module (pure Python, no I/O)

Key behaviours:
  - Queries USER_TABLES, USER_TAB_COLUMNS, USER_INDEXES,
    USER_CONSTRAINTS, USER_VIEWS, USER_TRIGGERS
  - Queries ALL_SEQUENCES, ALL_SYNONYMS and ALL_OBJECTS for the
    backend-specific sequence/synonym/package families
  - parse_* methods are pure Python — shared by sync and async introspectors

Design principle: Sync and Async are separate and cannot coexist.
- OracleIntrospector: for synchronous backends
- AsyncOracleIntrospector: for asynchronous backends
"""

import copy
from dataclasses import replace
from typing import TYPE_CHECKING, Any, Dict, FrozenSet, List, Optional, Protocol, Tuple, runtime_checkable

if TYPE_CHECKING:  # pragma: no cover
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

from rhosocial.activerecord.backend.introspection.base import (
    IntrospectorMixin,
    AbstractIntrospector,
    AsyncAbstractIntrospector,
)
from rhosocial.activerecord.backend.introspection.cache import IntrospectionCache
from rhosocial.activerecord.backend.introspection.executor import (
    IntrospectorExecutor,
    AsyncIntrospectorExecutor,
)
from rhosocial.activerecord.backend.introspection.types import (
    IntrospectionDatabaseInfo,
    IntrospectionTableInfo,
    TableType,
    IntrospectionColumnInfo,
    ColumnNullable,
    IndexInfo,
    IndexColumnInfo,
    IndexType,
    IntrospectionForeignKeyInfo,
    ReferentialAction,
    IntrospectionViewInfo,
    IntrospectionTriggerInfo,
    IntrospectionScope,
    ColumnValueFrequency,
    ProfileSource,
    TableState,
    StorageOptionsState,
    PartitionState,
    PartitionBound,
    PartitionScheme,
    IndexState,
    ConstraintState,
    SequenceState,
    DerivedObjectState,
    ItemKind,
)
from rhosocial.activerecord.backend.expression.types import DataType
from .type_parser import OracleTypeParser
from .status_introspector import (
    OracleStatusIntrospector,
    AsyncOracleStatusIntrospector,
)
from .types import (
    OracleColumnDataProfile,
    OracleConstraintInfo,
    OraclePackageInfo,
    OraclePartitionInfo,
    OraclePartitionStrategy,
    OracleRoutineInfo,
    OracleRoutineParameter,
    OracleSequenceInfo,
    OracleSynonymInfo,
    OracleTypeAttributeInfo,
    OracleTypeInfo,
)

#: Cache namespaces for the schema-object families core has no scope for.
#: Sequences have ``IntrospectionScope.SEQUENCE`` of their own; synonyms,
#: packages, routines and types are schema-level objects, so they share
#: ``IntrospectionScope.SCHEMA`` and are told apart by these ``extra`` values
#: rather than by overloading a scope that means something else.
_SYNONYM_FAMILY = "oracle:synonyms"
_PACKAGE_FAMILY = "oracle:packages"
_PROCEDURE_FAMILY = "oracle:procedures"
_FUNCTION_FAMILY = "oracle:functions"
_TYPE_FAMILY = "oracle:types"
#: Partitions and constraints belong to a table, so they share
#: ``IntrospectionScope.TABLE`` with the table's own entry and are told apart
#: by these ``extra`` values.
_PARTITION_FAMILY = "partitions"
_PARTITION_STATS_FAMILY = "partitions:stats"
_CONSTRAINT_FAMILY = "oracle:constraints"
#: The neutral-state answers have their own cache namespace even where the
#: underlying catalogue question is shared with an older family.
_TABLE_STATE_FAMILY = "oracle:table-state"
_INDEX_STATE_FAMILY = "oracle:index-states"
_CONSTRAINT_STATE_FAMILY = "oracle:constraint-states"
_SEQUENCE_STATE_FAMILY = "oracle:sequence-states"
_SCHEMA_LIST_FAMILY = "oracle:schema-list"
_DERIVED_OBJECT_FAMILY = "oracle:derived-objects"

#: Oracle's partition strategy, as the core neutral vocabulary names it.
#: ``UNKNOWN`` is a partitioned table whose strategy the dictionary did not
#: spell recognisably; it is still partitioned, so it must not collapse to
#: ``None`` (which means "not partitioned").
_PARTITION_SCHEME_BY_STRATEGY = {
    OraclePartitionStrategy.RANGE: PartitionScheme.RANGE,
    OraclePartitionStrategy.LIST: PartitionScheme.LIST,
    OraclePartitionStrategy.HASH: PartitionScheme.HASH,
    OraclePartitionStrategy.COMPOSITE: PartitionScheme.COMPOSITE,
    OraclePartitionStrategy.INTERVAL: PartitionScheme.INTERVAL,
    OraclePartitionStrategy.UNKNOWN: PartitionScheme.EXPRESSION,
}

#: The ``ALL_CONSTRAINTS.CONSTRAINT_TYPE`` letters, in the neutral vocabulary.
_CONSTRAINT_KIND_BY_CODE = {
    "P": "primary_key",
    "U": "unique",
    "C": "check",
    "R": "foreign_key",
    "V": "with_check_option",
    "O": "read_only",
    "H": "hash_expression",
    "F": "ref",
    "S": "supplemental_logging",
}


def _as_int(value: Any) -> Optional[int]:
    """The byte count a ``NUMBER`` arithmetic answer carries, as an int.

    Oracle answers ``BLOCKS * BLOCK_SIZE`` as a ``NUMBER``, which the
    driver returns as a :class:`~decimal.Decimal`; ``IntrospectionTableInfo``
    declares the slot an ``Optional[int]``. A value that cannot be read as a
    whole number stays ``None`` -- unknown is an answer, and a size the
    catalogue cannot express is not zero.
    """
    if value is None:
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _as_bool(value: Any) -> bool:
    """Whether a ``'YES'``/``'NO'`` or ``'Y'``/``'N'`` dictionary flag is set.

    Oracle spells its flags both ways: the object views use ``YES``/``NO``,
    ``ALL_ARGUMENTS.DEFAULTED`` uses ``Y``/``N``. Both are read here so a
    caller does not have to know which view an answer came from. ``None`` --
    the absence of a row, as in the ``LEFT`` half of a join -- is a false
    flag, which is why this answers ``False`` rather than ``None``.
    """
    if value is None:
        return False
    return str(value).strip().upper() in ("YES", "Y")


def _as_date_text(value: Any) -> Optional[str]:
    """A dictionary timestamp as text, or ``None`` when the view has none.

    The objects in this module format their timestamps as strings so the
    value survives JSON/CSV formatting unchanged; the driver's ``datetime``
    would otherwise be re-encoded by each output format.
    """
    return str(value) if value is not None else None


def _word_is(value: Any, word: str) -> bool:
    """Whether a dictionary column carries *word* as a set flag.

    Oracle spells some flags ``YES`` (``PREDEFINED``, ``INHERITED``) and
    others by repeating the flag's own name (``RELY``, ``BAD``), so a single
    ``YES`` test cannot read both. The comparison is on the whole word: a
    NULL flag means "not set" and is ``False``.
    """
    return value is not None and str(value).strip().upper() == word.upper()


def _bool_or_none(value: Any) -> Optional[bool]:
    """``_as_bool`` for a flag whose absence is meaningful rather than false.

    ``ALL_TYPES.FINAL`` and ``INSTANTIABLE`` are absent for a collection
    type, where the question does not apply; answering ``False`` there would
    claim the type is non-final. ``None`` keeps the three states distinct.
    """
    return None if value is None else _as_bool(value)

#: The object kinds the table listing can report, in core's vocabulary.
#: The dictionary spells them for what they are -- ``ALL_TABLES`` answers
#: ``TABLE``, ``ALL_VIEWS`` ``VIEW`` and ``ALL_MVIEWS`` ``MATERIALIZED VIEW``
#: -- and each maps to the member that says the same. ``BASE TABLE`` is kept
#: for a caller replaying rows recorded before the listing named the kind;
#: every statement this backend creates now answers ``TABLE``.
_TABLE_TYPE_BY_KIND = {
    "TABLE": TableType.BASE_TABLE,
    "BASE TABLE": TableType.BASE_TABLE,
    "VIEW": TableType.VIEW,
    "MATERIALIZED VIEW": TableType.MATERIALIZED_VIEW,
}

#: The dictionary types whose *declared* size is a number of characters.
#: ``CHAR_LENGTH`` answers it for these, and ``DATA_LENGTH`` is the byte
#: count -- the same number only for a single-byte character set.
_CHARACTER_TYPES = frozenset(
    {"CHAR", "VARCHAR", "VARCHAR2", "NCHAR", "NVARCHAR2"}
)

#: The dictionary types whose precision and scale are numbers of decimal
#: digits. ``DATA_PRECISION``/``DATA_SCALE`` answer for these and nothing
#: else: on a ``TIMESTAMP`` column ``DATA_SCALE`` is the fractional-seconds
#: precision, which is a different dimension.
_NUMERIC_TYPES = frozenset({"NUMBER", "FLOAT"})


@runtime_checkable
class _ConfigHolder(Protocol):
    """A backend-shaped object that carries a connection config."""

    config: Any


@runtime_checkable
class _UsernameHolder(Protocol):
    """A config-shaped object that names the connected user."""

    username: Optional[str]


@runtime_checkable
class _VersionHolder(Protocol):
    """A backend-shaped object that records the measured server version."""

    _version: Optional[Tuple[int, ...]]


class OracleIntrospectorMixin(IntrospectorMixin):
    """Mixin providing shared Oracle-specific introspection logic.

    Both OracleIntrospector and AsyncOracleIntrospector inherit
    from this mixin to share:
    - Default schema handling
    - Oracle version detection
    - parse_* implementations
    """

    #: The ``ItemKind`` members Oracle has objects for and this introspector
    #: answers from a catalogue. Every one of these must query -- returning
    #: ``False`` here would report a backend gap as an absence on the server.
    ITEM_EXISTS_ANSWERED: FrozenSet[ItemKind] = frozenset(
        {
            ItemKind.SCHEMA,
            ItemKind.TYPE,
            ItemKind.DOMAIN,
            ItemKind.FUNCTION,
            ItemKind.SEQUENCE,
            ItemKind.TABLE,
            ItemKind.INDEX,
            ItemKind.TABLESPACE,
        }
    )

    #: The ``ItemKind`` members Oracle has no objects for at all. ``False`` is
    #: a definite answer for these, not "cannot tell".
    ITEM_EXISTS_ABSENT: FrozenSet[ItemKind] = frozenset(
        {
            ItemKind.EXTENSION,
            ItemKind.PARTITION_FUNCTION,
            ItemKind.PARTITION_SCHEME,
            ItemKind.FULLTEXT_CATALOG,
        }
    )

    #: The server version an answered kind first exists at. A kind absent here
    #: exists on every Oracle release this backend talks to. ``DOMAIN`` is the
    #: 23ai data use case domain: before 23ai there is no such object, so a
    #: measured older server answers ``False`` rather than querying a view that
    #: does not exist there.
    ITEM_EXISTS_MIN_VERSION: Dict[ItemKind, Tuple[int, ...]] = {
        ItemKind.DOMAIN: (23, 0),
    }

    @property
    def default_schema(self) -> str:
        """Return the Oracle schema (owner) from the backend config."""
        backend = self._backend
        if isinstance(backend, _ConfigHolder) and isinstance(
            backend.config, _UsernameHolder
        ):
            username = backend.config.username
            return username.upper() if username else ""
        return ""

    def _normalise_owner(self, owner: Optional[str]) -> str:
        """Fold an optional owner to the spelling the data dictionary uses.

        Every query in this module filters ``..._owner = ?`` with an upper
        case bind, because Oracle stores unquoted identifiers upper case.
        Folding here as well means the cache key and the bind value agree:
        ``owner="ar_crm"`` and ``owner="AR_CRM"`` are one question, asked
        once. ``None`` means "the connected user's schema", the same
        default the table and view methods take.
        """
        if owner is None:
            return self.default_schema
        return owner.upper()

    def _normalise_schema(self, schema: Optional[str]) -> str:
        """Fold an optional table schema the same way :meth:`_normalise_owner` does."""
        if schema is None:
            return self.default_schema
        return schema.upper()

    def _get_version(self) -> Optional[Tuple[int, ...]]:
        """Return the Oracle server version tuple from the backend, or ``None``.

        ``None`` is a real answer here, not a gap: the backend leaves its
        version unset when the caller stated none and
        :meth:`~..backend.OracleBackend.get_server_version` could not measure
        one, and it used to report ``(19, 0, 0)`` in both cases — a version
        nobody measured, which every version gate then compared against.
        """
        backend = self._backend
        return backend._version if isinstance(backend, _VersionHolder) else None

    def _refuse_item_kind(self, kind: ItemKind, reason: str) -> None:
        """Refuse an ``ItemKind`` this introspector cannot answer.

        A supported kind must never fall through to ``False``: that would
        report this backend's missing catalogue query as an absence on the
        server. The refusal names the kind so the gap is actionable.
        """
        from ....dialect.exceptions import UnsupportedFeatureError

        raise UnsupportedFeatureError(
            self.dialect.name,
            f"item_exists for ItemKind.{kind.name} ({reason})",
        )

    def _item_kind_is_supported(self, kind: ItemKind) -> bool:
        """Whether this server is known to have objects of *kind*.

        A measured version older than the kind's first release answers
        ``False`` (the engine has none). An unmeasured version refuses: it
        cannot tell whether the engine has the object, and guessing either way
        would be the wrong answer this method exists to prevent.
        """
        minimum = self.ITEM_EXISTS_MIN_VERSION.get(kind)
        if minimum is None:
            return True
        version = self._get_version()
        if version is None:
            self._refuse_item_kind(
                kind,
                "the server version was not measured, so the engine's objects "
                "cannot be classified",
            )
        return version >= minimum

    # ------------------------------------------------------------------ #
    # Statement factories — the questions, as trees the dialect spells
    #
    # Nothing here formats: each factory returns a statement object, and the
    # dialect's ``format_*_query_statement`` writes the SQL. A caller formats
    # with ``.to_sql()``. The primary key is a constraint (not the index
    # listing core reads), so it has a question of its own; sequences,
    # synonyms and packages are Oracle's own families. All four live in
    # ``expression/introspection.py``.
    # ------------------------------------------------------------------ #

    def primary_key_statement(
        self, *, table_name: str, schema: str
    ) -> "OraclePrimaryKeyQueryStatement":
        """Return the statement that lists one table's primary-key columns."""
        from ..expression.introspection import OraclePrimaryKeyQueryStatement

        return OraclePrimaryKeyQueryStatement(
            self.dialect, table_name=table_name, schema=schema
        )

    def sequence_list_statement(self, *, owner: str) -> "OracleSequenceListQueryStatement":
        """Return the statement that lists the sequences one owner has."""
        from ..expression.introspection import OracleSequenceListQueryStatement

        return OracleSequenceListQueryStatement(self.dialect, owner=owner.upper())

    def sequence_info_statement(
        self, *, sequence_name: str, owner: str
    ) -> "OracleSequenceInfoQueryStatement":
        """Return the statement that asks for one sequence by name."""
        from ..expression.introspection import OracleSequenceInfoQueryStatement

        return OracleSequenceInfoQueryStatement(
            self.dialect, sequence_name=sequence_name.upper(), owner=owner.upper()
        )

    def synonym_list_statement(self, *, owner: str) -> "OracleSynonymListQueryStatement":
        """Return the statement that lists the synonyms one owner has."""
        from ..expression.introspection import OracleSynonymListQueryStatement

        return OracleSynonymListQueryStatement(self.dialect, owner=owner.upper())

    def synonym_info_statement(
        self, *, synonym_name: str, owner: str
    ) -> "OracleSynonymInfoQueryStatement":
        """Return the statement that asks for one synonym by name."""
        from ..expression.introspection import OracleSynonymInfoQueryStatement

        return OracleSynonymInfoQueryStatement(
            self.dialect, synonym_name=synonym_name.upper(), owner=owner.upper()
        )

    def package_list_statement(self, *, owner: str) -> "OraclePackageListQueryStatement":
        """Return the statement that lists one schema's package specifications."""
        from ..expression.introspection import OraclePackageListQueryStatement

        return OraclePackageListQueryStatement(self.dialect, owner=owner.upper())

    def partition_list_statement(
        self, *, table_name: str, schema: str, include_stats: bool = False
    ) -> "OraclePartitionListQueryStatement":
        """Return the statement that lists one table's partitions."""
        from ..expression.introspection import OraclePartitionListQueryStatement

        return OraclePartitionListQueryStatement(
            self.dialect,
            table_name=table_name,
            schema=schema,
            include_stats=include_stats,
        )

    def table_state_statement(
        self, *, table_name: str, schema: str
    ) -> "OracleTableStateQueryStatement":
        """Return the statement that asks for one table's physical facts."""
        from ..expression.introspection import OracleTableStateQueryStatement

        return OracleTableStateQueryStatement(
            self.dialect, table_name=table_name, schema=schema
        )

    def index_state_statement(
        self, *, table_name: str, schema: str
    ) -> "OracleIndexStateQueryStatement":
        """Return the statement that lists one table's indexes and their state."""
        from ..expression.introspection import OracleIndexStateQueryStatement

        return OracleIndexStateQueryStatement(
            self.dialect, table_name=table_name, schema=schema
        )

    def schema_list_statement(self) -> "OracleSchemaListQueryStatement":
        """Return the statement that lists the schemas this instance exposes."""
        from ..expression.introspection import OracleSchemaListQueryStatement

        return OracleSchemaListQueryStatement(self.dialect)

    def routine_list_statement(
        self, *, owner: str, routine_kind: str
    ) -> "OracleRoutineListQueryStatement":
        """Return the statement that lists one owner's standalone routines."""
        from ..expression.introspection import OracleRoutineListQueryStatement

        return OracleRoutineListQueryStatement(
            self.dialect, owner=owner.upper(), routine_kind=routine_kind.upper()
        )

    def type_list_statement(self, *, owner: str) -> "OracleTypeListQueryStatement":
        """Return the statement that lists one owner's named types."""
        from ..expression.introspection import OracleTypeListQueryStatement

        return OracleTypeListQueryStatement(self.dialect, owner=owner.upper())

    def constraint_list_statement(
        self, *, table_name: str, schema: str
    ) -> "OracleConstraintListQueryStatement":
        """Return the statement that lists one table's constraints."""
        from ..expression.introspection import OracleConstraintListQueryStatement

        return OracleConstraintListQueryStatement(
            self.dialect, table_name=table_name, schema=schema
        )

    def table_exists_statement(
        self, *, table_name: str, schema: str
    ) -> "OracleTableExistsQueryStatement":
        """Return the statement that asks whether a table exists."""
        from ..expression.introspection import OracleTableExistsQueryStatement

        return OracleTableExistsQueryStatement(
            self.dialect, table_name=table_name.upper(), schema=schema.upper()
        )

    def index_exists_statement(
        self, *, index_name: str, owner: str
    ) -> "OracleIndexExistsQueryStatement":
        """Return the statement that asks whether a named index exists."""
        from ..expression.introspection import OracleIndexExistsQueryStatement

        return OracleIndexExistsQueryStatement(
            self.dialect, index_name=index_name.upper(), owner=owner.upper()
        )

    def tablespace_exists_statement(
        self, *, tablespace_name: str
    ) -> "OracleTablespaceExistsQueryStatement":
        """Return the statement that asks whether a tablespace exists."""
        from ..expression.introspection import OracleTablespaceExistsQueryStatement

        return OracleTablespaceExistsQueryStatement(
            self.dialect, tablespace_name=tablespace_name.upper()
        )

    def domain_exists_statement(
        self, *, domain_name: str, owner: str
    ) -> "OracleDomainExistsQueryStatement":
        """Return the statement that asks whether a named domain exists."""
        from ..expression.introspection import OracleDomainExistsQueryStatement

        return OracleDomainExistsQueryStatement(
            self.dialect, domain_name=domain_name.upper(), owner=owner.upper()
        )


    # ------------------------------------------------------------------ #
    # Parse methods — pure Python, no I/O
    # ------------------------------------------------------------------ #

    def parse_database_info(self, rows: List[Dict[str, Any]]) -> IntrospectionDatabaseInfo:
        # ``self.server_version`` is the contract's I/O-free answer: the adapted
        # dialect, then what the backend last learned from its server. It never
        # raises, unlike the strict ``dialect.version``, which is why a parser
        # reads it: a status surface must be able to say "unknown" rather than
        # refuse to report the database at all.
        version = self.server_version
        # Reported as the string "unknown" rather than a fabricated number: this
        # is a status surface, and a status surface that invents a version is the
        # same defect as a dialect that invents one. ``(0, 0, 0)`` is the matching
        # tuple convention, so a caller can read ``version_tuple`` without a
        # None check and still see that nothing was measured.
        version_str = (
            ".".join(str(v) for v in version) if version else "unknown"
        )
        version_tuple = tuple(version[:3]) if version else (0, 0, 0)
        schema = self.default_schema

        db_row = rows[0] if rows else {}

        return IntrospectionDatabaseInfo(
            name=schema,
            version=version_str,
            version_tuple=version_tuple,
            vendor="Oracle",
            encoding=db_row.get("CHARSET"),
            collation=db_row.get("LANGUAGE"),
        )

    def parse_tables(
        self, rows: List[Dict[str, Any]], schema: Optional[str]
    ) -> List[IntrospectionTableInfo]:
        target_schema = schema if schema is not None else self.default_schema
        tables = []
        for row in rows:
            # The kind is what the statement asked for and the catalogue
            # answered: a view is not a table because it was listed beside one.
            # A row carrying no kind at all is a table row from a caller that
            # did not project it, which is what the listing used to assume for
            # every row; the statement below always names it.
            kind = str(row.get("TABLE_TYPE") or "TABLE").upper()
            tables.append(
                IntrospectionTableInfo(
                    name=row["TABLE_NAME"],
                    schema=target_schema,
                    table_type=_TABLE_TYPE_BY_KIND.get(kind, TableType.BASE_TABLE),
                    comment=row.get("COMMENTS"),
                    row_count=row.get("NUM_ROWS"),
                    size_bytes=_as_int(row.get("DATA_LENGTH")),
                    create_time=None,  # Oracle doesn't store creation time
                    update_time=str(row["LAST_ANALYZED"]) if row.get("LAST_ANALYZED") else None,
                )
            )
        return tables

    def parse_columns(
        self,
        rows: List[Dict[str, Any]],
        table_name: str,
        schema: str,
        primary_keys: List[str] = None,
    ) -> List[IntrospectionColumnInfo]:
        pk_set = set(primary_keys or [])
        columns = []
        for row in rows:
            nullable = (
                ColumnNullable.NULLABLE
                if row.get("NULLABLE") == "Y"
                else ColumnNullable.NOT_NULL
            )
            data_type = row.get("DATA_TYPE", "VARCHAR2")
            declared_type = str(data_type).upper()
            # Create full data type string
            if data_type in ("NUMBER", "FLOAT"):
                precision = row.get("DATA_PRECISION")
                scale = row.get("DATA_SCALE")
                if precision is not None:
                    if scale is not None and scale > 0:
                        data_type_full = f"{data_type}({precision},{scale})"
                    else:
                        data_type_full = f"{data_type}({precision})"
                else:
                    data_type_full = data_type
            elif data_type in ("VARCHAR2", "CHAR", "NVARCHAR2", "NCHAR"):
                char_length = row.get("CHAR_LENGTH") or row.get("DATA_LENGTH")
                data_type_full = f"{data_type}({char_length})"
            elif data_type == "RAW":
                # RAW's declared width is its whole identity — two RAW columns
                # of different widths are different columns — and DATA_LENGTH
                # holds it exactly: 16 for a RAW(16), 64 for a RAW(64), with
                # DATA_PRECISION and DATA_SCALE both NULL. Leaving it out sent
                # every RAW column through the parser as a bare "RAW", which
                # could only come back with an invented width.
                # https://docs.oracle.com/en/database/oracle/oracle-database/26/sqlrf/Data-Types.html
                data_type_full = f"RAW({row.get('DATA_LENGTH')})"
            else:
                data_type_full = data_type

            # Each dimension of a column has its own dictionary column, and
            # they are not interchangeable. A NUMBER(12,2) column has
            # DATA_LENGTH 22 -- bytes of storage, not a character length --
            # while its width is DATA_PRECISION 12 and DATA_SCALE 2. A
            # VARCHAR2(n CHAR) column has CHAR_LENGTH n and DATA_LENGTH up to
            # 4n bytes. A TIMESTAMP(6) column carries 6 in DATA_SCALE, which is
            # the fractional-seconds precision rather than a decimal scale. So
            # each field is filled from the column that means it, and stays
            # None where no column means it.
            character_maximum_length = None
            numeric_precision = None
            numeric_scale = None
            datetime_precision = None
            if declared_type in _NUMERIC_TYPES:
                numeric_precision = row.get("DATA_PRECISION")
                numeric_scale = row.get("DATA_SCALE")
            elif declared_type in _CHARACTER_TYPES:
                character_maximum_length = row.get("CHAR_LENGTH")
                if character_maximum_length is None:
                    # CHAR_LENGTH arrived in 9i; on an older server the byte
                    # count is all there is, and it is the same number for a
                    # single-byte character set. Only character types take this
                    # fallback -- for any other type DATA_LENGTH means bytes of
                    # storage and would be a length claim of the wrong kind.
                    character_maximum_length = row.get("DATA_LENGTH")
            elif declared_type.startswith("TIMESTAMP"):
                datetime_precision = row.get("DATA_SCALE")

            col_name = row["COLUMN_NAME"]
            # Parse the full type string into a structured DataType so that
            # SchemaDiffer._columns_equivalent can compare two DataType
            # instances with `!=` — class plus the fields named by PARAMETERS —
            # instead of raw string comparison (core #108).
            #
            # Type-spelling parsing is a backend-local, introspection-only
            # concern. Core's DataType.parse_data_type_str is a fallback that
            # returns CustomType for every spelling (there is deliberately no
            # dialect.parse_type shim in the post-refactor core), so Oracle's
            # own parser is the one that turns a catalog spelling into the
            # same core type node a declaration would have produced.
            parsed_data_type: Optional[DataType] = None
            try:
                parsed_data_type = OracleTypeParser(self._backend.dialect).parse(
                    data_type_full
                )
            except Exception:
                # Unparseable type strings fall back to None; the differ
                # then degrades to data_type string comparison.
                parsed_data_type = None
            columns.append(
                IntrospectionColumnInfo(
                    name=col_name,
                    table_name=table_name,
                    schema=schema,
                    ordinal_position=row["COLUMN_ID"],
                    data_type=data_type.lower(),
                    data_type_full=data_type_full,
                    parsed_data_type=parsed_data_type,
                    nullable=nullable,
                    default_value=row.get("DATA_DEFAULT"),
                    is_primary_key=col_name in pk_set,
                    is_unique=False,  # Determined separately
                    is_auto_increment=_as_bool(row.get("IDENTITY_COLUMN")),
                    comment=None,  # Oracle column comments require separate query
                    character_maximum_length=character_maximum_length,
                    numeric_precision=numeric_precision,
                    numeric_scale=numeric_scale,
                    datetime_precision=datetime_precision,
                    charset=row.get("CHARACTER_SET_NAME"),
                )
            )
        return columns

    # ------------------------------------------------------------------ #
    # Data profiles -- what the columns hold, as the last statistics said
    # ------------------------------------------------------------------ #

    def parse_column_data_profiles(
        self, rows: List[Dict[str, Any]], schema: str, table_name: str
    ) -> List[Any]:
        """Project ``ALL_TAB_COLUMNS`` statistics rows into profiles.

        The runtime type is :class:`OracleColumnDataProfile` -- core's profile
        plus the dictionary fields core has no slot for. The annotation is the
        wide one because that class extends a core dataclass and ``List`` is
        invariant, so naming the subclass here would narrow a slot core
        declares as ``List[ColumnDataProfile]``.

        Three things happen here that the dictionary cannot do for itself:

        * ``NUM_NULLS`` becomes a *fraction*, and its denominator is
          ``NUM_NULLS + SAMPLE_SIZE`` rather than ``SAMPLE_SIZE`` alone.
          ``SAMPLE_SIZE`` is the number of rows the statistics were computed
          over **that were not null**: Oracle counts the nulls separately in
          ``NUM_NULLS`` and leaves them out of the sample size. Dividing by it
          alone therefore reports nulls per non-null row rather than per row,
          and a column that is 60% null over 1000 rows comes out as
          600/400 = 1.5 -- a fraction above 1, which is the arithmetic saying
          the denominator was the wrong population. The rows the statistics
          actually describe are the two parts added together, so that total is
          both the fraction's denominator and the profile's ``row_count``; the
          two travel together, or the count would not be the one the fraction
          was derived from. A missing ``NUM_NULLS`` or ``SAMPLE_SIZE`` leaves
          both ``None`` -- a total needs both parts -- and a zero total (an
          analysed but empty table) leaves the fraction undefined rather than
          zero. ``sample_size`` still travels as its own named field, nulls
          excluded, so a caller can see how much of the table was sampled
          without having to un-add the total.
        * ``source`` is ``ESTIMATE`` when ``LAST_ANALYZED`` records a vintage
          and ``UNKNOWN`` when it does not. Both are estimates; the rule for
          this family is that an estimate must be able to say when it was
          collected, and a column that has never been analysed has no
          vintage to give. Its statistics columns are all NULL, so the
          profile reports ``None`` for every figure -- a column whose shape
          is known and whose contents are not, which is a different answer
          from "no such column" and must not be smoothed into zeros.

        ``min_value``/``max_value`` are always ``None``, and it is a fact
        about Oracle rather than about this parser. The dictionary holds the
        extremes in ``LOW_VALUE``/``HIGH_VALUE`` as RAW, in the column's
        internal encoding: for ``NUMBER`` that is a mantissa/exponent byte
        string, for ``DATE`` seven bytes of century-to-second, and neither is
        readable as it stands. Converting needs
        ``DBMS_STATS.CONVERT_RAW_VALUE``, a PL/SQL procedure whose result type
        is the column's own, so it cannot be called from a SELECT and would
        need one PL/SQL round trip per column. Casting the RAW to text would
        produce bytes a caller cannot compare, which is worse than an honest
        ``None``; the follow-up, if there is one, is the per-column decode and
        not a shortcut here.

        ``distinct_count`` is ``NUM_DISTINCT`` and needs no adjustment: Oracle
        computes it over the non-null sampled rows and reports it as a count
        of distinct *values*, not as a share of anything. How exact that count
        is depends on the histogram -- under ``FREQUENCY`` every distinct
        value has its own bucket and the count is exact, otherwise it is an
        estimate derived from the sample. ``histogram`` carries which, rather
        than this parser guessing at the confidence.
        """
        profiles: List[Any] = []
        for row in rows or []:
            column_name = row.get("COLUMN_NAME")
            if not column_name:
                # A row with no column name is not a profile of anything. It
                # can only come from a projection that dropped the name.
                continue

            sample_size = _as_int(row.get("SAMPLE_SIZE"))
            null_count = _as_int(row.get("NUM_NULLS"))
            # ``SAMPLE_SIZE`` is the non-null part of the rows sampled, and
            # ``NUM_NULLS`` is the null part; adding them gives the rows the
            # statistics describe. Either part missing means the total is
            # unknown, and a zero total means the fraction has no denominator.
            row_count: Optional[int] = None
            null_fraction = None
            if sample_size is not None and null_count is not None:
                row_count = sample_size + null_count
                if row_count:
                    null_fraction = float(null_count) / float(row_count)

            collected_at = row.get("LAST_ANALYZED")
            profiles.append(
                OracleColumnDataProfile(
                    schema=row.get("OWNER") or schema,
                    table_name=row.get("TABLE_NAME") or table_name,
                    column_name=str(column_name),
                    null_fraction=null_fraction,
                    distinct_count=_as_int(row.get("NUM_DISTINCT")),
                    min_value=None,
                    max_value=None,
                    row_count=row_count,
                    source=(
                        ProfileSource.ESTIMATE
                        if collected_at is not None
                        else ProfileSource.UNKNOWN
                    ),
                    collected_at=(
                        str(collected_at) if collected_at is not None else None
                    ),
                    sample_size=sample_size,
                    histogram=row.get("HISTOGRAM"),
                    data_type=row.get("DATA_TYPE"),
                )
            )
        return profiles

    def parse_column_value_samples(
        self, rows: List[Dict[str, Any]]
    ) -> List[ColumnValueFrequency]:
        """Project the grouped listing into value/frequency rows.

        The statement is a ``GROUP BY`` over the rows, so each answer carries
        an exact ``COUNT(*)`` and no share: ``count`` is filled and
        ``frequency`` stays ``None``. Deriving the share needs the table's
        row count, which this query does not carry -- a caller that wants it
        can divide by the profile's ``row_count``, and a parser that divided
        would have had to assume which count was the denominator.

        This override exists because of the keys: Oracle's dictionary and
        driver fold an unquoted name to upper case, so the rows arrive as
        ``VALUE``/``COUNT`` where core's generic projection looks for
        ``value``/``count``. A ``NULL`` value is kept -- it is the row the
        ``GROUP BY`` produced for the nulls in the column, and a member of
        the domain like any other.
        """
        found: List[ColumnValueFrequency] = []
        for row in rows or []:
            if "VALUE" not in row:
                continue
            found.append(
                ColumnValueFrequency(
                    value=row.get("VALUE"),
                    count=_as_int(row.get("COUNT")),
                    frequency=None,
                )
            )
        return found

    def parse_indexes(
        self,
        rows: List[Dict[str, Any]],
        table_name: str,
        schema: str,
    ) -> List[IndexInfo]:
        """Project ``INDEX_NAME``/``INDEX_TYPE``/... rows onto ``IndexInfo``.

        Three facts core's ``IndexInfo`` can express come from this engine's
        own vocabulary:

        * ``is_visible`` is ``VISIBILITY``: an ``INVISIBLE`` index is one the
          optimiser may not choose on its own.
        * ``IndexColumnInfo.expression`` is ``COLUMN_EXPRESSION`` from
          ``ALL_IND_EXPRESSIONS``; it is ``None`` for a plain column key.
        * ``extra["iot"]`` marks an index on an index-organized table
          (``ALL_TABLES.IOT_TYPE``, or the ``IOT - TOP`` index type).

        ``IndexType`` maps only what core's enum holds: the B-tree family
        (``NORMAL``, ``NORMAL/REV``, ``FUNCTION-BASED NORMAL`` and its
        ``/REV`` spelling, and the ``IOT - TOP`` top index).  A bitmap, domain,
        cluster or LOB index stays ``UNKNOWN`` because core has no member for
        it, and inventing one would be a structural claim the enum does not
        make; ``extra["oracle_index_type"]`` keeps the exact spelling, with
        ``extra["bitmap"]`` / ``extra["function_based"]`` set beside it.
        """
        index_type_map = {
            "NORMAL": IndexType.BTREE,
            "NORMAL/REV": IndexType.BTREE,
            "FUNCTION-BASED NORMAL": IndexType.BTREE,
            "FUNCTION-BASED NORMAL/REV": IndexType.BTREE,
            "IOT - TOP": IndexType.BTREE,
        }
        index_map: Dict[str, IndexInfo] = {}
        for row in rows:
            idx_name = row.get("INDEX_NAME", "")
            # ``CONSTRAINT_TYPE`` is projected from the constraint that *owns*
            # the index, and the join is narrowed to ``P``: a value here means
            # this index is the primary key's own index, NULL means it is not.
            constraint_type = str(row.get("CONSTRAINT_TYPE") or "").upper()
            is_primary = constraint_type == "P"
            if idx_name not in index_map:
                idx_type_str = str(row.get("INDEX_TYPE") or "NORMAL").upper()
                uniqueness = str(row.get("UNIQUENESS") or "NONUNIQUE").upper()
                visibility = str(row.get("VISIBILITY") or "VISIBLE").upper()
                iot_type = str(row.get("IOT_TYPE") or "").upper()
                extra: Dict[str, Any] = {"oracle_index_type": idx_type_str}
                if "BITMAP" in idx_type_str:
                    extra["bitmap"] = True
                if idx_type_str.startswith("FUNCTION-BASED"):
                    extra["function_based"] = True
                if iot_type in ("IOT", "IOT_OVERFLOW", "IOT_MAPPING") or idx_type_str.startswith("IOT"):
                    extra["iot"] = True
                index_map[idx_name] = IndexInfo(
                    name=idx_name,
                    table_name=table_name,
                    schema=schema,
                    # A primary key is unique whether or not the UNIQUENESS
                    # column said so, so the two facts are reported together
                    # rather than letting one contradict the other.
                    is_unique=uniqueness == "UNIQUE" or is_primary,
                    is_primary=is_primary,
                    index_type=index_type_map.get(idx_type_str, IndexType.UNKNOWN),
                    is_visible=visibility != "INVISIBLE",
                    columns=[],
                    extra=extra,
                )
            elif is_primary:
                # Rows for one index arrive one per column; the facts about the
                # index itself are read from the column that brings them.
                index_map[idx_name].is_primary = True
                index_map[idx_name].is_unique = True
            descend = str(row.get("DESCEND") or "ASC").upper()
            index_map[idx_name].columns.append(
                IndexColumnInfo(
                    name=row.get("COLUMN_NAME", ""),
                    ordinal_position=int(row.get("COLUMN_POSITION", 1)),
                    is_descending=descend == "DESC",
                    expression=row.get("COLUMN_EXPRESSION") or None,
                )
            )
        return list(index_map.values())

    def parse_foreign_keys(
        self,
        rows: List[Dict[str, Any]],
        table_name: str,
        schema: str,
    ) -> List[IntrospectionForeignKeyInfo]:
        action_map = {
            "NO ACTION": ReferentialAction.NO_ACTION,
            "CASCADE": ReferentialAction.CASCADE,
            "SET NULL": ReferentialAction.SET_NULL,
            "SET DEFAULT": ReferentialAction.SET_DEFAULT,
        }
        fk_map: Dict[str, IntrospectionForeignKeyInfo] = {}
        for row in rows:
            fk_name = row.get("CONSTRAINT_NAME", "")
            if fk_name not in fk_map:
                delete_rule = (row.get("DELETE_RULE") or "NO ACTION").upper()
                fk_map[fk_name] = IntrospectionForeignKeyInfo(
                    name=fk_name,
                    table_name=table_name,
                    schema=schema,
                    referenced_table=row.get("REFERENCED_TABLE_NAME", ""),
                    on_update=ReferentialAction.NO_ACTION,  # Oracle doesn't support ON UPDATE
                    on_delete=action_map.get(delete_rule, ReferentialAction.NO_ACTION),
                    columns=[],
                    referenced_columns=[],
                )
            fk_map[fk_name].columns.append(row.get("COLUMN_NAME", ""))
            fk_map[fk_name].referenced_columns.append(row.get("REFERENCED_COLUMN_NAME", ""))
        return list(fk_map.values())

    def parse_views(
        self, rows: List[Dict[str, Any]], schema: str
    ) -> List[IntrospectionViewInfo]:
        return [
            IntrospectionViewInfo(
                name=row.get("VIEW_NAME", ""),
                schema=schema,
                definition=row.get("TEXT_VC") or row.get("TEXT"),
                check_option=None,  # Oracle doesn't have CHECK OPTION info in all_views
                is_updatable=row.get("READ_ONLY") != "Y",
            )
            for row in rows
        ]

    def parse_view_info(
        self,
        rows: List[Dict[str, Any]],
        view_name: str,
        schema: str,
    ) -> Optional[IntrospectionViewInfo]:
        if not rows:
            return None
        row = rows[0]
        return IntrospectionViewInfo(
            name=row.get("VIEW_NAME", view_name),
            schema=schema,
            definition=row.get("VIEW_DEFINITION"),
            check_option=None,
            is_updatable=row.get("READ_ONLY") != "Y",
        )

    def parse_triggers(
        self, rows: List[Dict[str, Any]], schema: str
    ) -> List[IntrospectionTriggerInfo]:
        triggers = []
        for row in rows:
            trigger_type = row.get("TRIGGER_TYPE", "")
            triggering_event = row.get("TRIGGERING_EVENT", "")
            # Parse events (comma-separated)
            events = [e.strip() for e in triggering_event.split(" OR ")] if triggering_event else []

            triggers.append(
                IntrospectionTriggerInfo(
                    name=row.get("TRIGGER_NAME", ""),
                    table_name=row.get("TABLE_NAME", ""),
                    schema=schema,
                    timing=trigger_type,  # BEFORE, AFTER, INSTEAD OF
                    events=events,
                    definition=row.get("TRIGGER_BODY"),
                )
            )
        return triggers

    # ------------------------------------------------------------------ #
    # Parse methods — the schema-object families
    # ------------------------------------------------------------------ #

    def parse_sequences(self, rows: List[Dict[str, Any]]) -> List[OracleSequenceInfo]:
        """Turn ``ALL_SEQUENCES`` rows into sequence value objects."""
        return [
            OracleSequenceInfo(
                name=row.get("SEQUENCE_NAME", ""),
                owner=row.get("SEQUENCE_OWNER", ""),
                min_value=row.get("MIN_VALUE"),
                max_value=row.get("MAX_VALUE"),
                increment=row.get("INCREMENT_BY"),
                cycle=row.get("CYCLE_FLAG") == "Y",
                cache_size=row.get("CACHE_SIZE"),
                order=row.get("ORDER_FLAG") == "Y",
                last_number=row.get("LAST_NUMBER"),
            )
            for row in rows
        ]

    def parse_sequence_info(
        self, rows: List[Dict[str, Any]], name: str, owner: str
    ) -> Optional[OracleSequenceInfo]:
        """Turn one ``ALL_SEQUENCES`` row into a sequence value object.

        ``None`` means the sequence is not visible in that schema, which
        is a real answer: the caller asked about one object and there is
        no such object.
        """
        if not rows:
            return None
        row = rows[0]
        return OracleSequenceInfo(
            name=row.get("SEQUENCE_NAME", name),
            owner=row.get("SEQUENCE_OWNER", owner),
            min_value=row.get("MIN_VALUE"),
            max_value=row.get("MAX_VALUE"),
            increment=row.get("INCREMENT_BY"),
            cycle=row.get("CYCLE_FLAG") == "Y",
            cache_size=row.get("CACHE_SIZE"),
            order=row.get("ORDER_FLAG") == "Y",
            last_number=row.get("LAST_NUMBER"),
        )

    def parse_synonyms(self, rows: List[Dict[str, Any]]) -> List[OracleSynonymInfo]:
        """Turn ``ALL_SYNONYMS`` rows into synonym value objects.

        ``is_public`` is derived from the owner rather than from a flag:
        Oracle has no separate public-synonym view, and ``PUBLIC`` is the
        owner row that marks one.
        """
        return [
            OracleSynonymInfo(
                name=row.get("SYNONYM_NAME", ""),
                owner=row.get("OWNER", ""),
                table_owner=row.get("TABLE_OWNER", ""),
                table_name=row.get("TABLE_NAME", ""),
                db_link=row.get("DB_LINK"),
                is_public=row.get("OWNER") == "PUBLIC",
            )
            for row in rows
        ]

    def parse_synonym_info(
        self, rows: List[Dict[str, Any]], name: str, owner: str
    ) -> Optional[OracleSynonymInfo]:
        """Turn one ``ALL_SYNONYMS`` row into a synonym value object."""
        if not rows:
            return None
        row = rows[0]
        return OracleSynonymInfo(
            name=row.get("SYNONYM_NAME", name),
            owner=row.get("OWNER", owner),
            table_owner=row.get("TABLE_OWNER", ""),
            table_name=row.get("TABLE_NAME", ""),
            db_link=row.get("DB_LINK"),
            is_public=row.get("OWNER") == "PUBLIC",
        )

    def parse_packages(self, rows: List[Dict[str, Any]]) -> List[OraclePackageInfo]:
        """Turn ``ALL_OBJECTS`` package-specification rows into value objects."""
        packages = []
        for row in rows:
            created = row.get("CREATED")
            last_ddl = row.get("LAST_DDL_TIME")
            packages.append(
                OraclePackageInfo(
                    name=row.get("OBJECT_NAME", ""),
                    owner=row.get("OWNER", ""),
                    status=row.get("STATUS", ""),
                    created_time=str(created) if created is not None else None,
                    last_ddl_time=str(last_ddl) if last_ddl is not None else None,
                )
            )
        return packages

    # ------------------------------------------------------------------ #
    # Parse methods -- partitions, routines, types, constraints
    # ------------------------------------------------------------------ #

    def _declared_data_type(
        self,
        base: Optional[str],
        precision: Any = None,
        scale: Any = None,
        char_length: Any = None,
    ) -> Optional[str]:
        """The declared spelling of a type, with its width folded in.

        ``DATA_PRECISION``/``DATA_SCALE`` describe numbers and
        ``CHAR_LENGTH`` character types; the same three readings apply to a
        routine argument and a type attribute. A width the dictionary did
        not report stays out rather than being invented.
        """
        if not base:
            return None
        declared = str(base)
        upper = declared.upper()
        if upper in _NUMERIC_TYPES and precision is not None:
            if scale is not None and scale > 0:
                return f"{declared}({precision},{scale})"
            return f"{declared}({precision})"
        if upper in _CHARACTER_TYPES and char_length:
            return f"{declared}({char_length})"
        return declared

    def _partition_strategy(
        self, row: Dict[str, Any]
    ) -> OraclePartitionStrategy:
        """Derive the strategy Oracle stores across two columns.

        ``ALL_PART_TABLES`` names the top level in ``PARTITIONING_TYPE`` and
        the second level in ``SUBPARTITIONING_TYPE``; an interval table is
        RANGE with an ``INTERVAL`` expression. A table that is both
        subpartitioned and interval-partitioned answers ``COMPOSITE`` -- its
        declared structure -- and keeps the interval expression in its own
        field. ``SUBPARTITIONING_TYPE`` spells "not subpartitioned" as
        ``NONE`` rather than as ``NULL``, so that word is the absence it is.
        """
        raw = str(row.get("PARTITIONING_TYPE") or "").upper()
        sub = str(row.get("SUBPARTITIONING_TYPE") or "").upper()
        interval = row.get("INTERVAL")
        # ``SUBPARTITIONING_TYPE`` is the word ``NONE`` for a table that is
        # not subpartitioned, not NULL, so "a subpartitioning type exists"
        # has to exclude that word.
        if sub and sub != "NONE":
            return OraclePartitionStrategy.COMPOSITE
        if raw == "INTERVAL" or interval:
            return OraclePartitionStrategy.INTERVAL
        try:
            return OraclePartitionStrategy(raw)
        except ValueError:
            return OraclePartitionStrategy.UNKNOWN

    def parse_partitions(
        self,
        rows: List[Dict[str, Any]],
        table_name: str = "",
        schema: str = "",
    ) -> List[OraclePartitionInfo]:
        """Turn ``ALL_TAB_PARTITIONS`` rows into partition value objects."""
        partitions = []
        for row in rows or []:
            partition_name = row.get("PARTITION_NAME")
            if not partition_name:
                continue
            partitions.append(
                OraclePartitionInfo(
                    owner=row.get("OWNER") or schema,
                    table_name=row.get("TABLE_NAME") or table_name,
                    partition_name=str(partition_name),
                    strategy=self._partition_strategy(row),
                    partition_position=_as_int(row.get("PARTITION_POSITION")),
                    high_value=row.get("HIGH_VALUE"),
                    high_value_length=_as_int(row.get("HIGH_VALUE_LENGTH")),
                    tablespace_name=row.get("TABLESPACE_NAME"),
                    subpartition_count=_as_int(row.get("SUBPARTITION_COUNT")),
                    subpartition_strategy=(
                        str(row.get("SUBPARTITIONING_TYPE")).upper()
                        if str(row.get("SUBPARTITIONING_TYPE") or "").upper() != "NONE"
                        else None
                    ),
                    interval=row.get("INTERVAL"),
                    row_count=_as_int(row.get("NUM_ROWS")),
                    size_bytes=_as_int(row.get("SIZE_BYTES")),
                    compression=row.get("COMPRESSION"),
                    segment_created=row.get("SEGMENT_CREATED"),
                    read_only=row.get("READ_ONLY"),
                    extra={
                        "partition_type": row.get("PARTITIONING_TYPE"),
                        "partition_count": _as_int(row.get("PARTITION_COUNT")),
                        "def_subpartition_count": _as_int(
                            row.get("DEF_SUBPARTITION_COUNT")
                        ),
                    },
                )
            )
        return partitions

    def parse_table_state(
        self,
        rows: List[Dict[str, Any]],
        table_name: str = "",
        schema: str = "",
    ) -> TableState:
        """Turn one ``ALL_TABLES`` row into the neutral table-state shape.

        A missing row still answers a :class:`TableState`: the caller asked
        about a named table, and the neutral shape carries the name and the
        defaults rather than a second, backend-specific way of saying
        "absent". Oracle's ``TEMPORARY`` flag is the one kind word the view
        carries; ``IOT_TYPE`` and ``LOGGING`` are traits beside it.
        """
        row = rows[0] if rows else {}
        temporary = _word_is(row.get("TEMPORARY"), "Y")
        iot_type = row.get("IOT_TYPE")
        logging = row.get("LOGGING")
        traits = []
        if iot_type:
            traits.append(str(iot_type).strip().lower())
        if _word_is(logging, "NO"):
            traits.append("nologging")
        raw = {
            key: row.get(key)
            for key in ("TEMPORARY", "TABLESPACE_NAME", "COMPRESSION",
                        "COMPRESS_FOR", "IOT_TYPE", "LOGGING")
            if row.get(key) is not None
        }
        return TableState(
            name=str(row.get("TABLE_NAME") or table_name).upper(),
            schema=str(row.get("OWNER") or schema) or None,
            kind="temporary" if temporary else "regular",
            traits=tuple(traits),
            storage=StorageOptionsState(
                tablespace=row.get("TABLESPACE_NAME"),
                compression=row.get("COMPRESSION"),
                raw={
                    "compress_for": row.get("COMPRESS_FOR"),
                },
            ),
            comment=row.get("COMMENTS"),
            raw=raw,
        )

    def parse_partition_state(
        self,
        partitions: List[OraclePartitionInfo],
        table_name: str = "",
        schema: str = "",
        include_stats: bool = False,
    ) -> PartitionState:
        """Project the partition listing onto the neutral state shape.

        An empty partition listing is the catalogue answering "this table is
        not partitioned", not "cannot tell": the answer is a
        :class:`PartitionState` whose ``scheme`` is ``None``. A bare ``None``
        would be a second way to say the same thing, and callers must not
        have to test for it. An interval partition's expression is the neutral
        ``auto_extend`` flag; the statistics slots are filled only when the
        caller asked for them.
        """
        if not partitions:
            return PartitionState(scheme=None)
        first = partitions[0]
        interval = next((p.interval for p in partitions if p.interval), None)
        bounds = tuple(
            PartitionBound(
                name=p.partition_name,
                upper=p.high_value,
                is_maxvalue=p.is_max_value,
                subpartition_count=p.subpartition_count or 0,
                row_count=p.row_count if include_stats else None,
                size_bytes=p.size_bytes if include_stats else None,
                tablespace=p.tablespace_name,
            )
            for p in partitions
        )
        return PartitionState(
            scheme=_PARTITION_SCHEME_BY_STRATEGY.get(
                first.strategy, PartitionScheme.EXPRESSION
            ),
            auto_extend=interval is not None,
            bounds=bounds,
            raw={
                "partition_count": first.extra.get("partition_count"),
                "strategy": first.strategy.value,
                "interval": interval,
            },
        )

    def parse_index_states(
        self,
        rows: List[Dict[str, Any]],
        table_name: str = "",
        schema: str = "",
    ) -> List[IndexState]:
        """Project one table's index rows onto the neutral state shape.

        The rows may repeat an index when more than one constraint names it;
        the backing constraint is the first non-null name, and the index is
        reported once. ``STATUS`` is Oracle's global index state, so an
        ``UNUSABLE`` index is reported ``usable=False`` -- the fact a
        migration plan must see before it relies on the index.
        """
        entries: Dict[str, Dict[str, Any]] = {}
        order: List[str] = []
        for row in rows or []:
            name = row.get("INDEX_NAME")
            if not name:
                continue
            key = str(name)
            if key not in entries:
                status = row.get("STATUS")
                visibility = row.get("VISIBILITY")
                entries[key] = {
                    "name": key,
                    "table": str(row.get("TABLE_NAME") or table_name).upper(),
                    "schema": row.get("OWNER") or schema,
                    "unique": _word_is(row.get("UNIQUENESS"), "UNIQUE"),
                    "method": row.get("INDEX_TYPE"),
                    "visible": (
                        True
                        if visibility is None
                        else _word_is(visibility, "VISIBLE")
                    ),
                    "usable": (
                        True if status is None else _word_is(status, "VALID")
                    ),
                    "backs_constraint": row.get("CONSTRAINT_NAME"),
                    "raw": {
                        "status": status,
                        "visibility": visibility,
                        "index_type": row.get("INDEX_TYPE"),
                    },
                }
                order.append(key)
            elif entries[key]["backs_constraint"] is None:
                entries[key]["backs_constraint"] = row.get("CONSTRAINT_NAME")
        return [
            IndexState(
                name=entries[key]["name"],
                table=entries[key]["table"],
                schema=entries[key]["schema"],
                unique=entries[key]["unique"],
                method=entries[key]["method"],
                visible=entries[key]["visible"],
                usable=entries[key]["usable"],
                backs_constraint=entries[key]["backs_constraint"],
                raw=entries[key]["raw"],
            )
            for key in order
        ]

    def parse_constraint_states(
        self,
        rows: List[Dict[str, Any]],
        table_name: str = "",
        schema: str = "",
    ) -> List[ConstraintState]:
        """Project constraint rows onto the neutral state shape.

        Oracle states enforcement in ``STATUS`` (``ENABLED``/``DISABLED``)
        and validation in ``VALIDATED`` (``VALIDATED``/``NOT VALIDATED``);
        the two are independent answers. ``DISABLED`` therefore sets
        ``disabled`` and clears ``enforced``, while ``NOT VALIDATED`` only
        clears ``validated``.
        """
        states: List[ConstraintState] = []
        for constraint in self.parse_constraints(rows, table_name, schema):
            disabled = _word_is(constraint.status, "DISABLED")
            states.append(
                ConstraintState(
                    name=constraint.name,
                    table=constraint.table_name,
                    kind=_CONSTRAINT_KIND_BY_CODE.get(
                        str(constraint.constraint_type).upper(),
                        str(constraint.constraint_type),
                    ),
                    schema=constraint.owner,
                    validated=_word_is(constraint.validated, "VALIDATED"),
                    enforced=not disabled,
                    deferred=_word_is(constraint.deferred, "DEFERRED"),
                    disabled=disabled,
                    backing_index=constraint.index_name,
                    raw={
                        "constraint_type": constraint.constraint_type,
                        "status": constraint.status,
                        "validated": constraint.validated,
                        "deferrable": constraint.deferrable,
                        "rely": constraint.rely,
                        "bad": constraint.bad,
                    },
                )
            )
        return states

    def parse_sequence_states(
        self, sequences: List[OracleSequenceInfo]
    ) -> List[SequenceState]:
        """Project the sequence listing onto the neutral state shape.

        Oracle does not record an owning column natively -- identity
        sequences are linked through the identity column's own dictionary
        view -- so ``owned_by`` stays ``None`` rather than being guessed
        from a naming convention. ``start`` is ``None`` for the same reason:
        ``ALL_SEQUENCES`` reports no ``START_WITH``.
        """
        return [
            SequenceState(
                name=sequence.name,
                schema=sequence.owner,
                owned_by=None,
                start=None,
                increment=sequence.increment,
                raw={
                    "min_value": sequence.min_value,
                    "max_value": sequence.max_value,
                    "cycle": sequence.cycle,
                    "cache_size": sequence.cache_size,
                    "order": sequence.order,
                    "last_number": sequence.last_number,
                },
            )
            for sequence in sequences
        ]

    def parse_schema_names(self, rows: List[Dict[str, Any]]) -> List[str]:
        """Read the owner names from an ``ALL_USERS`` listing."""
        return [
            str(row.get("USERNAME")).upper()
            for row in rows or []
            if row.get("USERNAME")
        ]

    def parse_routines(self, rows: List[Dict[str, Any]]) -> List[OracleRoutineInfo]:
        """Turn joined ``ALL_PROCEDURES``/``ALL_ARGUMENTS`` rows into routines.

        The rows arrive one per argument, so they are grouped on the object
        and subprogram identifiers. Position 0 is a function's return
        value; every other position is a parameter. A routine with no
        arguments arrives as one row with every argument column null, which
        is why that row still creates the routine.
        """
        entries: Dict[Tuple[Any, Any, Any, Any], Dict[str, Any]] = {}
        order: List[Tuple[Any, Any, Any, Any]] = []
        for row in rows or []:
            owner = row.get("OWNER") or ""
            name = row.get("OBJECT_NAME") or ""
            key = (
                owner,
                name,
                row.get("OBJECT_ID"),
                row.get("SUBPROGRAM_ID"),
            )
            if key not in entries:
                entries[key] = {
                    "owner": owner,
                    "name": name,
                    "kind": str(row.get("OBJECT_TYPE") or "").upper(),
                    "object_id": _as_int(row.get("OBJECT_ID")),
                    "subprogram_id": _as_int(row.get("SUBPROGRAM_ID")),
                    "status": row.get("STATUS"),
                    "authid": row.get("AUTHID"),
                    "deterministic": _as_bool(row.get("DETERMINISTIC")),
                    "pipelined": _as_bool(row.get("PIPELINED")),
                    "aggregate": _as_bool(row.get("AGGREGATE")),
                    "parallel": _as_bool(row.get("PARALLEL")),
                    "result_cache": _as_bool(row.get("RESULT_CACHE")),
                    "interface": row.get("INTERFACE"),
                    "impl_type_name": row.get("IMPL_TYPE_NAME"),
                    "polymorphic": row.get("POLYMORPHIC"),
                    "overload": row.get("OVERLOAD"),
                    "parameters": [],
                    "return_type": None,
                    "created_time": _as_date_text(row.get("CREATED")),
                    "last_ddl_time": _as_date_text(row.get("LAST_DDL_TIME")),
                }
                order.append(key)

            entry = entries[key]
            position = _as_int(row.get("POSITION"))
            if position is None:
                # A routine with no arguments: ALL_ARGUMENTS omitted it from
                # 12.1.0.2 on, and the LEFT join's missing side is all null.
                continue
            data_level = _as_int(row.get("DATA_LEVEL"))
            if data_level not in (None, 0):
                # Before 18c a composite argument arrived as one row per
                # nested component. Only the top-level row is the parameter;
                # the nested rows describe its type and would duplicate it.
                continue
            data_type = self._declared_data_type(
                row.get("DATA_TYPE"),
                row.get("DATA_PRECISION"),
                row.get("DATA_SCALE"),
                row.get("CHAR_LENGTH"),
            )
            if position == 0:
                entry["return_type"] = data_type
                continue
            entry["parameters"].append(
                OracleRoutineParameter(
                    name=row.get("ARGUMENT_NAME"),
                    position=position,
                    data_type=data_type,
                    mode=row.get("IN_OUT"),
                    defaulted=_as_bool(row.get("DEFAULTED")),
                    default_value=row.get("DEFAULT_VALUE"),
                    type_owner=row.get("TYPE_OWNER"),
                    type_name=row.get("TYPE_NAME"),
                    precision=_as_int(row.get("DATA_PRECISION")),
                    scale=_as_int(row.get("DATA_SCALE")),
                    char_length=_as_int(row.get("CHAR_LENGTH")),
                )
            )

        return [
            OracleRoutineInfo(
                owner=entry["owner"],
                name=entry["name"],
                kind=entry["kind"],
                object_id=entry["object_id"],
                subprogram_id=entry["subprogram_id"],
                status=entry["status"],
                authid=entry["authid"],
                deterministic=entry["deterministic"],
                pipelined=entry["pipelined"],
                aggregate=entry["aggregate"],
                parallel=entry["parallel"],
                result_cache=entry["result_cache"],
                interface=entry["interface"],
                impl_type_name=entry["impl_type_name"],
                polymorphic=entry["polymorphic"],
                overload=entry["overload"],
                parameters=entry["parameters"],
                return_type=entry["return_type"],
                comment=None,
                created_time=entry["created_time"],
                last_ddl_time=entry["last_ddl_time"],
            )
            for entry in (entries[key] for key in order)
        ]

    def _type_kind(self, row: Dict[str, Any]) -> str:
        """The kind of named type, from the two dictionaries that describe it.

        ``COLL_TYPE`` answers for a collection (``TABLE`` for a nested table,
        ``VARYING ARRAY`` for a VARRAY); ``TYPECODE`` answers for an object
        type. A collection type that appears in both views is named by its
        collection shape, which is the more specific fact.
        """
        collection_type = str(row.get("COLL_TYPE") or "").upper()
        type_code = str(row.get("TYPECODE") or "").upper()
        if collection_type.startswith("VARYING ARRAY"):
            return "VARRAY"
        if "TABLE" in collection_type:
            return "NESTED TABLE"
        if collection_type:
            return "COLLECTION"
        return type_code or "UNKNOWN"

    def parse_types(self, rows: List[Dict[str, Any]]) -> List[OracleTypeInfo]:
        """Turn the unioned type rows into named type value objects.

        The union returns one row per object-type attribute and one row per
        collection, so the rows are grouped on the owner and type name and
        the attributes appended in dictionary order. A collection carries no
        attribute rows and so keeps an empty attribute list.
        """
        entries: Dict[Tuple[str, str], Dict[str, Any]] = {}
        order: List[Tuple[str, str]] = []
        for row in rows or []:
            owner = row.get("OWNER") or ""
            name = row.get("TYPE_NAME") or ""
            key = (owner, name)
            if key not in entries:
                entries[key] = {
                    "owner": owner,
                    "name": name,
                    "kind": self._type_kind(row),
                    "type_code": row.get("TYPECODE"),
                    "attributes_count": _as_int(row.get("ATTRIBUTES")),
                    "methods_count": _as_int(row.get("METHODS")),
                    "predefined": _as_bool(row.get("PREDEFINED")),
                    "incomplete": _as_bool(row.get("INCOMPLETE")),
                    "final": _bool_or_none(row.get("FINAL")),
                    "instantiable": _bool_or_none(row.get("INSTANTIABLE")),
                    "supertype_owner": row.get("SUPERTYPE_OWNER"),
                    "supertype_name": row.get("SUPERTYPE_NAME"),
                    "collection_type": row.get("COLL_TYPE"),
                    "element_type": row.get("ELEM_TYPE_NAME"),
                    "element_type_owner": row.get("ELEM_TYPE_OWNER"),
                    "element_type_length": _as_int(row.get("ELEM_LENGTH")),
                    "element_type_precision": _as_int(row.get("ELEM_PRECISION")),
                    "element_type_scale": _as_int(row.get("ELEM_SCALE")),
                    "element_type_charset": row.get("ELEM_CHARSET"),
                    "upper_bound": _as_int(row.get("UPPER_BOUND")),
                    "status": row.get("STATUS"),
                    "created_time": _as_date_text(row.get("CREATED")),
                    "last_ddl_time": _as_date_text(row.get("LAST_DDL_TIME")),
                    "attributes": [],
                }
                order.append(key)

            attribute_name = row.get("ATTR_NAME")
            if attribute_name:
                entries[key]["attributes"].append(
                    OracleTypeAttributeInfo(
                        name=str(attribute_name),
                        data_type=self._declared_data_type(
                            row.get("ATTR_TYPE_NAME"),
                            row.get("ATTR_PRECISION"),
                            row.get("ATTR_SCALE"),
                            row.get("ATTR_LENGTH"),
                        ),
                        type_owner=row.get("ATTR_TYPE_OWNER"),
                        type_mod=row.get("ATTR_TYPE_MOD"),
                        length=_as_int(row.get("ATTR_LENGTH")),
                        precision=_as_int(row.get("ATTR_PRECISION")),
                        scale=_as_int(row.get("ATTR_SCALE")),
                        charset=row.get("ATTR_CHARSET"),
                        position=_as_int(row.get("ATTR_NO")),
                        inherited=_as_bool(row.get("ATTR_INHERITED")),
                        char_used=row.get("ATTR_CHAR_USED"),
                    )
                )

        return [
            OracleTypeInfo(
                owner=entry["owner"],
                name=entry["name"],
                kind=entry["kind"],
                type_code=entry["type_code"],
                attributes_count=entry["attributes_count"],
                methods_count=entry["methods_count"],
                predefined=entry["predefined"],
                incomplete=entry["incomplete"],
                final=entry["final"],
                instantiable=entry["instantiable"],
                supertype_owner=entry["supertype_owner"],
                supertype_name=entry["supertype_name"],
                collection_type=entry["collection_type"],
                element_type=entry["element_type"],
                element_type_owner=entry["element_type_owner"],
                element_type_length=entry["element_type_length"],
                element_type_precision=entry["element_type_precision"],
                element_type_scale=entry["element_type_scale"],
                element_type_charset=entry["element_type_charset"],
                upper_bound=entry["upper_bound"],
                status=entry["status"],
                created_time=entry["created_time"],
                last_ddl_time=entry["last_ddl_time"],
                attributes=entry["attributes"],
            )
            for entry in (entries[key] for key in order)
        ]

    def parse_constraints(
        self,
        rows: List[Dict[str, Any]],
        table_name: str = "",
        schema: str = "",
    ) -> List[OracleConstraintInfo]:
        """Turn joined ``ALL_CONSTRAINTS``/``ALL_CONS_COLUMNS`` rows into values.

        One constraint is one declaration plus its column rows, so the rows
        are grouped on the constraint name. A check constraint normally has
        no column rows and keeps an empty column list; ``SEARCH_CONDITION``
        carries its expression.
        """
        entries: Dict[str, Dict[str, Any]] = {}
        order: List[str] = []
        for row in rows or []:
            name = row.get("CONSTRAINT_NAME")
            if not name:
                continue
            key = str(name)
            if key not in entries:
                entries[key] = {
                    "owner": row.get("OWNER") or schema,
                    "table_name": row.get("TABLE_NAME") or table_name,
                    "name": key,
                    "constraint_type": row.get("CONSTRAINT_TYPE") or "",
                    "status": row.get("STATUS"),
                    "validated": row.get("VALIDATED"),
                    "generated": row.get("GENERATED"),
                    "deferrable": row.get("DEFERRABLE"),
                    "deferred": row.get("DEFERRED"),
                    "rely": _word_is(row.get("RELY"), "RELY"),
                    "bad": _word_is(row.get("BAD"), "BAD"),
                    "columns": [],
                    "search_condition": row.get("SEARCH_CONDITION"),
                    "index_name": row.get("INDEX_NAME"),
                    "referenced_owner": row.get("REFERENCED_OWNER"),
                    "referenced_constraint_name": row.get(
                        "REFERENCED_CONSTRAINT_NAME"
                    ),
                    "delete_rule": row.get("DELETE_RULE"),
                    "extra": {
                        "last_change": _as_date_text(row.get("LAST_CHANGE")),
                        "invalid": row.get("INVALID"),
                        "view_related": row.get("VIEW_RELATED"),
                    },
                }
                order.append(key)

            column_name = row.get("COLUMN_NAME")
            if column_name:
                entries[key]["columns"].append(str(column_name))

        return [
            OracleConstraintInfo(
                owner=entry["owner"],
                table_name=entry["table_name"],
                name=entry["name"],
                constraint_type=entry["constraint_type"],
                status=entry["status"],
                validated=entry["validated"],
                generated=entry["generated"],
                deferrable=entry["deferrable"],
                deferred=entry["deferred"],
                rely=entry["rely"],
                bad=entry["bad"],
                columns=entry["columns"],
                search_condition=entry["search_condition"],
                index_name=entry["index_name"],
                referenced_owner=entry["referenced_owner"],
                referenced_constraint_name=entry[
                    "referenced_constraint_name"
                ],
                delete_rule=entry["delete_rule"],
                extra=entry["extra"],
            )
            for entry in (entries[key] for key in order)
        ]


class OracleIntrospector(OracleIntrospectorMixin, AbstractIntrospector):
    """Synchronous introspector for Oracle backends.

    Provides introspection capabilities for Oracle databases using
    the data dictionary views (ALL_TABLES, ALL_TAB_COLUMNS, etc.).
    """

    def __init__(
        self,
        backend: Any,
        executor: IntrospectorExecutor,
        cache: Optional[IntrospectionCache] = None,
    ) -> None:
        super().__init__(backend, executor, cache)
        self._status_instance: Optional[OracleStatusIntrospector] = None

    # ------------------------------------------------------------------ #
    # status introspector
    # ------------------------------------------------------------------ #

    @property
    def status(self) -> OracleStatusIntrospector:
        """Oracle status introspector (lazily created)."""
        if self._status_instance is None:
            self._status_instance = OracleStatusIntrospector(self._backend)
        return self._status_instance

    # ------------------------------------------------------------------ #
    # get_table_info override
    # ------------------------------------------------------------------ #

    def get_table_info(
        self, table_name: str, schema: Optional[str] = None
    ) -> Optional[IntrospectionTableInfo]:
        key = self._cache.key(IntrospectionScope.TABLE, table_name, schema=schema)
        cached = self._cache.get(key)
        if cached is not None:
            return cached

        tables = self.list_tables(schema)
        table = next((t for t in tables if t.name == table_name.upper()), None)
        if table is None:
            return None

        table = copy.copy(table)
        table.columns = self.list_columns(table_name, schema)
        table.indexes = self.list_indexes(table_name, schema)
        table.foreign_keys = self.list_foreign_keys(table_name, schema)
        self._cache.set(key, table)
        return table

    # ------------------------------------------------------------------ #
    # get_view_info override: a view's columns are part of what it is
    # ------------------------------------------------------------------ #

    def get_view_info(
        self, view_name: str, schema: Optional[str] = None
    ) -> Optional[IntrospectionViewInfo]:
        """Return one view, including the columns it exposes.

        Oracle answers a view's columns from ``ALL_TAB_COLUMNS`` exactly as it
        does a table's -- a view has rows in the same dictionary view, with the
        same column metadata -- so the view is completed with the same
        ``list_columns`` call a table gets. Without it every view reported an
        empty column list, which is a claim about the view rather than a gap in
        the answer: a caller could not tell "this view selects no columns" from
        "nobody asked".

        The completed value is what goes into the cache. Caching the bare row
        first and then filling a copy would leave the next call with a view
        whose columns had gone missing again.
        """
        target_schema = schema if schema is not None else self.default_schema
        key = self._cache.key(IntrospectionScope.VIEW, view_name, schema=schema)
        cached = self._cache.get(key)
        if cached is not None:
            return cached

        sql, params = self.view_info_statement(view_name=view_name, schema=schema).to_sql()
        view = self.parse_view_info(self._executor.execute(sql, params), view_name, target_schema)
        if view is None:
            return None

        view = copy.copy(view)
        view.columns = self.list_columns(view_name, schema)
        self._cache.set(key, view)
        return view

    # ------------------------------------------------------------------ #
    # list_columns override to handle primary keys
    # ------------------------------------------------------------------ #

    def list_columns(
        self, table_name: str, schema: Optional[str] = None
    ) -> List[IntrospectionColumnInfo]:
        target_schema = schema if schema is not None else self.default_schema
        key = self._cache.key(IntrospectionScope.COLUMN, table_name, schema=target_schema)
        cached = self._cache.get(key)
        if cached is not None:
            return cached

        # Get primary key columns first
        pk_sql, pk_params = self.primary_key_statement(table_name=table_name, schema=target_schema).to_sql()
        primary_keys = [
            row.get("COLUMN_NAME") for row in self._executor.execute(pk_sql, pk_params)
        ]

        # Get columns
        sql, params = self.column_info_statement(table_name=table_name, schema=target_schema).to_sql()
        rows = self._executor.execute(sql, params)
        columns = self.parse_columns(rows, table_name, target_schema, primary_keys)

        self._cache.set(key, columns)
        return columns

    # ------------------------------------------------------------------ #
    # Schema objects: sequences, synonyms, packages
    #
    # These are Oracle's own answer to "what else is in this schema". They
    # are filtered by ``owner`` -- the schema argument every other method
    # calls ``schema`` -- and cached under the scope the object belongs to,
    # with an ``extra`` namespace where an existing scope would otherwise
    # be shared with a different family.
    # ------------------------------------------------------------------ #

    def list_sequences(self, owner: Optional[str] = None) -> List[OracleSequenceInfo]:
        """Return the sequences owned by *owner*.

        Args:
            owner: Oracle schema (owner) to list. ``None`` means the
                connected user's schema.

        Returns:
            The sequences, ordered by name. ``last_number`` is the next
            value the sequence would hand out, not the last one it handed
            out -- see :class:`~.types.OracleSequenceInfo`.
        """
        target_owner = self._normalise_owner(owner)
        key = self._cache.key(IntrospectionScope.SEQUENCE, schema=target_owner)
        cached = self._cache.get(key)
        if cached is not None:
            return cached

        sql, params = self.sequence_list_statement(owner=target_owner).to_sql()
        sequences = self.parse_sequences(self._executor.execute(sql, params))

        self._cache.set(key, sequences)
        return sequences

    def get_sequence_info(
        self, name: str, owner: Optional[str] = None
    ) -> Optional[OracleSequenceInfo]:
        """Return one sequence by name, or ``None`` if it does not exist.

        Args:
            name: Sequence name; folded to upper case like the dictionary
                stores it.
            owner: Oracle schema (owner) to look in. ``None`` means the
                connected user's schema.

        Returns:
            The sequence, or ``None``. A missing sequence is not cached:
            the cache cannot store ``None`` as a hit without turning
            "absent" into a value, so the next call asks again.
        """
        target_owner = self._normalise_owner(owner)
        key = self._cache.key(
            IntrospectionScope.SEQUENCE, name.upper(), schema=target_owner
        )
        cached = self._cache.get(key)
        if cached is not None:
            return cached

        sql, params = self.sequence_info_statement(sequence_name=name, owner=target_owner).to_sql()
        sequence = self.parse_sequence_info(
            self._executor.execute(sql, params), name.upper(), target_owner
        )
        if sequence is None:
            return None

        self._cache.set(key, sequence)
        return sequence

    def list_synonyms(self, owner: Optional[str] = None) -> List[OracleSynonymInfo]:
        """Return the synonyms owned by *owner*.

        Public synonyms have no schema of their own: they belong to
        ``PUBLIC``, and ``ALL_SYNONYMS`` records that as the ``OWNER``
        value rather than leaving it empty. So they are listed by asking
        for ``owner="PUBLIC"`` explicitly, never by folding them into a
        schema's private list -- a caller inspecting ``AR_CRM`` gets
        ``AR_CRM``'s aliases and not every global alias on the instance.

        Args:
            owner: Oracle schema (owner) to list, or ``"PUBLIC"`` for the
                public synonyms. ``None`` means the connected user's
                schema.

        Returns:
            The synonyms, ordered by name; ``is_public`` is true for the
            ``PUBLIC`` family.
        """
        target_owner = self._normalise_owner(owner)
        key = self._cache.key(
            IntrospectionScope.SCHEMA, schema=target_owner, extra=_SYNONYM_FAMILY
        )
        cached = self._cache.get(key)
        if cached is not None:
            return cached

        sql, params = self.synonym_list_statement(owner=target_owner).to_sql()
        synonyms = self.parse_synonyms(self._executor.execute(sql, params))

        self._cache.set(key, synonyms)
        return synonyms

    def get_synonym_info(
        self, name: str, owner: Optional[str] = None
    ) -> Optional[OracleSynonymInfo]:
        """Return one synonym by name, or ``None`` if it does not exist.

        Args:
            name: Synonym name.
            owner: Oracle schema (owner) to look in, or ``"PUBLIC"``.
                ``None`` means the connected user's schema.

        Returns:
            The synonym, or ``None``.
        """
        target_owner = self._normalise_owner(owner)
        key = self._cache.key(
            IntrospectionScope.SCHEMA,
            name.upper(),
            schema=target_owner,
            extra=_SYNONYM_FAMILY,
        )
        cached = self._cache.get(key)
        if cached is not None:
            return cached

        sql, params = self.synonym_info_statement(synonym_name=name, owner=target_owner).to_sql()
        synonym = self.parse_synonym_info(
            self._executor.execute(sql, params), name.upper(), target_owner
        )
        if synonym is None:
            return None

        self._cache.set(key, synonym)
        return synonym

    def list_packages(self, owner: Optional[str] = None) -> List[OraclePackageInfo]:
        """Return the PL/SQL package specifications owned by *owner*.

        Package bodies are not included: one package is one specification
        plus an optional body, and ``ALL_OBJECTS`` holds a row for each.
        Filtering on ``OBJECT_TYPE = 'PACKAGE'`` keeps the count honest.

        Args:
            owner: Oracle schema (owner) to list. ``None`` means the
                connected user's schema.

        Returns:
            The packages, ordered by name, with their compile status and
            last-DDL time.
        """
        target_owner = self._normalise_owner(owner)
        key = self._cache.key(
            IntrospectionScope.SCHEMA, schema=target_owner, extra=_PACKAGE_FAMILY
        )
        cached = self._cache.get(key)
        if cached is not None:
            return cached

        sql, params = self.package_list_statement(owner=target_owner).to_sql()
        packages = self.parse_packages(self._executor.execute(sql, params))

        self._cache.set(key, packages)
        return packages

    # ------------------------------------------------------------------ #
    # Table physical shape and declaration: partitions and constraints
    # ------------------------------------------------------------------ #

    def get_table_state(
        self, table_name: str, schema: Optional[str] = None
    ) -> TableState:
        """Read the table's kind, storage options, comment and partition scheme.

        The physical facts come from ``ALL_TABLES`` and its comment view; the
        partition scheme is the same :meth:`get_partition_state` answer a
        caller can ask for on its own. A table the catalogue does not list
        still yields a :class:`TableState` carrying the requested name, so
        the neutral shape has one way of saying "nothing else is known".
        An unpartitioned table's ``partitioning`` slot is always filled with
        an empty :class:`PartitionState` whose ``scheme`` is ``None``.
        """
        target_schema = self._normalise_schema(schema)
        key = self._cache.key(
            IntrospectionScope.TABLE,
            str(table_name).upper(),
            schema=target_schema,
            extra=_TABLE_STATE_FAMILY,
        )
        cached = self._cache.get(key)
        if cached is not None:
            return cached

        sql, params = self.table_state_statement(
            table_name=table_name, schema=target_schema
        ).to_sql()
        state = self.parse_table_state(
            self._executor.execute(sql, params),
            str(table_name).upper(),
            target_schema,
        )
        partitioning = self.get_partition_state(table_name, target_schema)
        state = replace(state, partitioning=partitioning)

        self._cache.set(key, state)
        return state

    def get_partition_state(
        self,
        table_name: str,
        schema: Optional[str] = None,
        include_stats: bool = False,
    ) -> PartitionState:
        """Read the table's partition scheme and bounds.

        An unpartitioned table answers a :class:`PartitionState` whose
        ``scheme`` is ``None`` -- never a bare ``None`` object: the join of
        the partition rows to the strategy row yields no row, and the empty
        listing is the catalogue saying "not partitioned". ``include_stats``
        decides whether ``NUM_ROWS`` and ``SIZE_BYTES`` are part of the
        question; the structural answer does not read them.
        """
        target_schema = self._normalise_schema(schema)
        key = self._cache.key(
            IntrospectionScope.TABLE,
            str(table_name).upper(),
            schema=target_schema,
            extra=(
                _PARTITION_STATS_FAMILY
                if include_stats
                else _PARTITION_FAMILY
            ),
        )
        cached = self._cache.get(key)
        if cached is not None:
            return cached

        sql, params = self.partition_list_statement(
            table_name=table_name, schema=target_schema, include_stats=include_stats
        ).to_sql()
        partitions = self.parse_partitions(
            self._executor.execute(sql, params),
            str(table_name).upper(),
            target_schema,
        )
        state = self.parse_partition_state(
            partitions, str(table_name).upper(), target_schema, include_stats
        )
        self._cache.set(key, state)
        return state

    def list_index_states(
        self, table_name: str, schema: Optional[str] = None
    ) -> List[IndexState]:
        """Read every index on the table, including usability and visibility."""
        target_schema = self._normalise_schema(schema)
        key = self._cache.key(
            IntrospectionScope.INDEX,
            str(table_name).upper(),
            schema=target_schema,
            extra=_INDEX_STATE_FAMILY,
        )
        cached = self._cache.get(key)
        if cached is not None:
            return cached

        sql, params = self.index_state_statement(
            table_name=table_name, schema=target_schema
        ).to_sql()
        states = self.parse_index_states(
            self._executor.execute(sql, params),
            str(table_name).upper(),
            target_schema,
        )
        self._cache.set(key, states)
        return states

    def list_constraint_states(
        self, table_name: str, schema: Optional[str] = None
    ) -> List[ConstraintState]:
        """Read every constraint on the table, including its validation state."""
        target_schema = self._normalise_schema(schema)
        key = self._cache.key(
            IntrospectionScope.TABLE,
            str(table_name).upper(),
            schema=target_schema,
            extra=_CONSTRAINT_STATE_FAMILY,
        )
        cached = self._cache.get(key)
        if cached is not None:
            return cached

        sql, params = self.constraint_list_statement(
            table_name=table_name, schema=target_schema
        ).to_sql()
        states = self.parse_constraint_states(
            self._executor.execute(sql, params),
            str(table_name).upper(),
            target_schema,
        )
        self._cache.set(key, states)
        return states

    def list_sequence_states(
        self, schema: Optional[str] = None
    ) -> List[SequenceState]:
        """Read the sequences this schema holds, with their owning columns."""
        target_owner = self._normalise_owner(schema)
        key = self._cache.key(
            IntrospectionScope.SEQUENCE,
            schema=target_owner,
            extra=_SEQUENCE_STATE_FAMILY,
        )
        cached = self._cache.get(key)
        if cached is not None:
            return cached

        states = self.parse_sequence_states(self.list_sequences(target_owner))
        self._cache.set(key, states)
        return states

    def list_schemas(self) -> List[str]:
        """Read the schema (owner) names the instance exposes."""
        key = self._cache.key(
            IntrospectionScope.SCHEMA, "*", extra=_SCHEMA_LIST_FAMILY
        )
        cached = self._cache.get(key)
        if cached is not None:
            return cached

        sql, params = self.schema_list_statement().to_sql()
        names = self.parse_schema_names(self._executor.execute(sql, params))
        self._cache.set(key, names)
        return names

    def list_derived_objects(
        self, table_name: str, schema: Optional[str] = None
    ) -> List[DerivedObjectState]:
        """Read the objects the engine created for a declaration on this table.

        Oracle has no separate catalogue for the index a primary-key or
        unique constraint created; ``ALL_CONSTRAINTS.INDEX_NAME`` is where it
        is recorded. Those indexes are reported as ``backing_index`` objects
        owned by the constraint.
        """
        target_schema = self._normalise_schema(schema)
        key = self._cache.key(
            IntrospectionScope.TABLE,
            str(table_name).upper(),
            schema=target_schema,
            extra=_DERIVED_OBJECT_FAMILY,
        )
        cached = self._cache.get(key)
        if cached is not None:
            return cached

        objects = [
            DerivedObjectState(
                kind="backing_index",
                name=constraint.index_name,
                owned_by=constraint.name,
                raw={
                    "constraint_type": constraint.constraint_type,
                    "constraint_name": constraint.name,
                },
            )
            for constraint in self.list_constraints(table_name, target_schema)
            if constraint.index_name
        ]
        self._cache.set(key, objects)
        return objects

    def item_exists(
        self,
        kind: ItemKind,
        name: str,
        schema: Optional[str] = None,
    ) -> bool:
        """Whether a shared object of this kind exists.

        Every :class:`ItemKind` is classified in
        :attr:`ITEM_EXISTS_ANSWERED` or :attr:`ITEM_EXISTS_ABSENT`, and the
        answer follows core's one rule:

        * an absent kind answers ``False`` -- the engine has no such objects;
        * an answered kind queries its catalogue and answers what it found;
        * an answered kind the server is too old for (``DOMAIN`` before 23ai)
          answers ``False``, and an unmeasured version refuses rather than
          guesses.

        Nothing falls through to ``False``: an undeclared kind refuses by
        name, so a missing catalogue query cannot disguise itself as absence.
        """
        if kind in self.ITEM_EXISTS_ABSENT:
            return False
        if kind not in self.ITEM_EXISTS_ANSWERED:
            self._refuse_item_kind(kind, "no catalogue answer is declared")
        if not self._item_kind_is_supported(kind):
            return False

        if kind == ItemKind.SCHEMA:
            return str(name).upper() in self.list_schemas()
        if kind == ItemKind.TYPE:
            return self.get_type_info(name, owner=schema) is not None
        if kind == ItemKind.SEQUENCE:
            return self.get_sequence_info(name, owner=schema) is not None
        if kind == ItemKind.FUNCTION:
            return self.get_function_info(name, owner=schema) is not None
        if kind == ItemKind.TABLE:
            sql, params = self.table_exists_statement(
                table_name=name, schema=self._normalise_schema(schema)
            ).to_sql()
            return bool(self._executor.execute(sql, params))
        if kind == ItemKind.INDEX:
            sql, params = self.index_exists_statement(
                index_name=name, owner=self._normalise_owner(schema)
            ).to_sql()
            return bool(self._executor.execute(sql, params))
        if kind == ItemKind.TABLESPACE:
            sql, params = self.tablespace_exists_statement(tablespace_name=name).to_sql()
            return bool(self._executor.execute(sql, params))
        if kind == ItemKind.DOMAIN:
            sql, params = self.domain_exists_statement(
                domain_name=name, owner=self._normalise_owner(schema)
            ).to_sql()
            return bool(self._executor.execute(sql, params))

        self._refuse_item_kind(kind, "the answer was not wired to a catalogue")

    def list_constraints(
        self, table_name: str, schema: Optional[str] = None
    ) -> List[OracleConstraintInfo]:
        """Return the constraints declared on *table_name*.

        Args:
            table_name: The constrained table.
            schema: Oracle schema (owner) of that table. ``None`` means the
                connected user's schema.

        Returns:
            The constraints, ordered by name and column position. Primary
            keys, unique keys, check constraints and foreign keys all
            appear; the index and foreign-key families remain separate
            answers about the same declarations.
        """
        target_schema = self._normalise_schema(schema)
        key = self._cache.key(
            IntrospectionScope.TABLE,
            str(table_name).upper(),
            schema=target_schema,
            extra=_CONSTRAINT_FAMILY,
        )
        cached = self._cache.get(key)
        if cached is not None:
            return cached

        sql, params = self.constraint_list_statement(
            table_name=table_name, schema=target_schema
        ).to_sql()
        constraints = self.parse_constraints(
            self._executor.execute(sql, params), str(table_name).upper(), target_schema
        )

        self._cache.set(key, constraints)
        return constraints

    # ------------------------------------------------------------------ #
    # Routines: standalone procedures and functions
    # ------------------------------------------------------------------ #

    def list_procedures(
        self, owner: Optional[str] = None
    ) -> List[OracleRoutineInfo]:
        """Return the standalone procedures owned by *owner*.

        Package subprograms are not included: a package's procedures belong
        to the package, and the package family already lists it. The
        parameters and return value travel with each procedure.
        """
        target_owner = self._normalise_owner(owner)
        key = self._cache.key(
            IntrospectionScope.SCHEMA, schema=target_owner, extra=_PROCEDURE_FAMILY
        )
        cached = self._cache.get(key)
        if cached is not None:
            return cached

        sql, params = self.routine_list_statement(
            owner=target_owner, routine_kind="PROCEDURE"
        ).to_sql()
        procedures = self.parse_routines(self._executor.execute(sql, params))

        self._cache.set(key, procedures)
        return procedures

    def get_procedure_info(
        self, name: str, owner: Optional[str] = None
    ) -> Optional[OracleRoutineInfo]:
        """Return one standalone procedure by name, or ``None``.

        The lookup reads the cached listing, so a caller that names several
        procedures asks once. An overloaded routine is returned as the first
        overload in subprogram order; use :meth:`list_procedures` to see
        every overload of a name.
        """
        target_owner = self._normalise_owner(owner)
        wanted = name.upper()
        for procedure in self.list_procedures(target_owner):
            if procedure.name == wanted:
                return procedure
        return None

    def list_functions(self, owner: Optional[str] = None) -> List[OracleRoutineInfo]:
        """Return the standalone functions owned by *owner*.

        The parameters and the return value (``ALL_ARGUMENTS`` position 0)
        travel with each function; packaged functions are excluded for the
        same reason packaged procedures are.
        """
        target_owner = self._normalise_owner(owner)
        key = self._cache.key(
            IntrospectionScope.SCHEMA, schema=target_owner, extra=_FUNCTION_FAMILY
        )
        cached = self._cache.get(key)
        if cached is not None:
            return cached

        sql, params = self.routine_list_statement(
            owner=target_owner, routine_kind="FUNCTION"
        ).to_sql()
        functions = self.parse_routines(self._executor.execute(sql, params))

        self._cache.set(key, functions)
        return functions

    def get_function_info(
        self, name: str, owner: Optional[str] = None
    ) -> Optional[OracleRoutineInfo]:
        """Return one standalone function by name, or ``None``.

        The same cached-listing lookup as :meth:`get_procedure_info`, and
        the same answer for an overloaded name: the first overload.
        """
        target_owner = self._normalise_owner(owner)
        wanted = name.upper()
        for function in self.list_functions(target_owner):
            if function.name == wanted:
                return function
        return None

    # ------------------------------------------------------------------ #
    # Types: object types, nested tables and VARRAYs
    # ------------------------------------------------------------------ #

    def list_types(self, owner: Optional[str] = None) -> List[OracleTypeInfo]:
        """Return the named types owned by *owner*.

        Object types, nested table types and VARRAYs appear together, with
        the object type's attributes carried in declared order. A collection
        reports its element type and (for a VARRAY) its upper bound.
        """
        target_owner = self._normalise_owner(owner)
        key = self._cache.key(
            IntrospectionScope.SCHEMA, schema=target_owner, extra=_TYPE_FAMILY
        )
        cached = self._cache.get(key)
        if cached is not None:
            return cached

        sql, params = self.type_list_statement(owner=target_owner).to_sql()
        types = self.parse_types(self._executor.execute(sql, params))

        self._cache.set(key, types)
        return types

    def get_type_info(
        self, name: str, owner: Optional[str] = None
    ) -> Optional[OracleTypeInfo]:
        """Return one named type by name, or ``None``.

        Types are few per schema and the listing carries the attributes, so
        the lookup reads the cached listing rather than asking a second
        question narrowed by name.
        """
        target_owner = self._normalise_owner(owner)
        wanted = name.upper()
        for type_info in self.list_types(target_owner):
            if type_info.name == wanted:
                return type_info
        return None


class AsyncOracleIntrospector(OracleIntrospectorMixin, AsyncAbstractIntrospector):
    """Asynchronous introspector for Oracle backends.

    Provides introspection capabilities for Oracle databases using
    the data dictionary views (ALL_TABLES, ALL_TAB_COLUMNS, etc.).
    """

    def __init__(
        self,
        backend: Any,
        executor: AsyncIntrospectorExecutor,
        cache: Optional[IntrospectionCache] = None,
    ) -> None:
        super().__init__(backend, executor, cache)
        self._status_instance: Optional[AsyncOracleStatusIntrospector] = None

    # ------------------------------------------------------------------ #
    # status introspector
    # ------------------------------------------------------------------ #

    @property
    def status(self) -> AsyncOracleStatusIntrospector:
        """Oracle status introspector (lazily created)."""
        if self._status_instance is None:
            self._status_instance = AsyncOracleStatusIntrospector(self._backend)
        return self._status_instance

    # ------------------------------------------------------------------ #
    # get_table_info override
    # ------------------------------------------------------------------ #

    async def get_table_info(
        self, table_name: str, schema: Optional[str] = None
    ) -> Optional[IntrospectionTableInfo]:
        key = self._cache.key(IntrospectionScope.TABLE, table_name, schema=schema)
        cached = self._cache.get(key)
        if cached is not None:
            return cached

        tables = await self.list_tables(schema)
        table = next((t for t in tables if t.name == table_name.upper()), None)
        if table is None:
            return None

        table = copy.copy(table)
        table.columns = await self.list_columns(table_name, schema)
        table.indexes = await self.list_indexes(table_name, schema)
        table.foreign_keys = await self.list_foreign_keys(table_name, schema)
        self._cache.set(key, table)
        return table

    # ------------------------------------------------------------------ #
    # get_view_info override: a view's columns are part of what it is
    # ------------------------------------------------------------------ #

    async def get_view_info(
        self, view_name: str, schema: Optional[str] = None
    ) -> Optional[IntrospectionViewInfo]:
        """Return one view, including the columns it exposes.

        The same completion the sync introspector performs, awaited: see there
        for why the columns are read from ``ALL_TAB_COLUMNS`` and why the
        completed value is what is cached.
        """
        target_schema = schema if schema is not None else self.default_schema
        key = self._cache.key(IntrospectionScope.VIEW, view_name, schema=schema)
        cached = self._cache.get(key)
        if cached is not None:
            return cached

        sql, params = self.view_info_statement(view_name=view_name, schema=schema).to_sql()
        view = self.parse_view_info(
            await self._executor.execute(sql, params), view_name, target_schema
        )
        if view is None:
            return None

        view = copy.copy(view)
        view.columns = await self.list_columns(view_name, schema)
        self._cache.set(key, view)
        return view

    # ------------------------------------------------------------------ #
    # list_columns override to handle primary keys
    # ------------------------------------------------------------------ #

    async def list_columns(
        self, table_name: str, schema: Optional[str] = None
    ) -> List[IntrospectionColumnInfo]:
        target_schema = schema if schema is not None else self.default_schema
        key = self._cache.key(IntrospectionScope.COLUMN, table_name, schema=target_schema)
        cached = self._cache.get(key)
        if cached is not None:
            return cached

        # Get primary key columns first
        pk_sql, pk_params = self.primary_key_statement(table_name=table_name, schema=target_schema).to_sql()
        primary_keys = [
            row.get("COLUMN_NAME")
            for row in await self._executor.execute(pk_sql, pk_params)
        ]

        # Get columns
        sql, params = self.column_info_statement(table_name=table_name, schema=target_schema).to_sql()
        rows = await self._executor.execute(sql, params)
        columns = self.parse_columns(rows, table_name, target_schema, primary_keys)

        self._cache.set(key, columns)
        return columns

    # ------------------------------------------------------------------ #
    # Schema objects: sequences, synonyms, packages
    #
    # Same names and signatures as the sync class, awaited. See the sync
    # implementation for what each family means.
    # ------------------------------------------------------------------ #

    async def list_sequences(self, owner: Optional[str] = None) -> List[OracleSequenceInfo]:
        """Return the sequences owned by *owner*."""
        target_owner = self._normalise_owner(owner)
        key = self._cache.key(IntrospectionScope.SEQUENCE, schema=target_owner)
        cached = self._cache.get(key)
        if cached is not None:
            return cached

        sql, params = self.sequence_list_statement(owner=target_owner).to_sql()
        sequences = self.parse_sequences(await self._executor.execute(sql, params))

        self._cache.set(key, sequences)
        return sequences

    async def get_sequence_info(
        self, name: str, owner: Optional[str] = None
    ) -> Optional[OracleSequenceInfo]:
        """Return one sequence by name, or ``None`` if it does not exist."""
        target_owner = self._normalise_owner(owner)
        key = self._cache.key(
            IntrospectionScope.SEQUENCE, name.upper(), schema=target_owner
        )
        cached = self._cache.get(key)
        if cached is not None:
            return cached

        sql, params = self.sequence_info_statement(sequence_name=name, owner=target_owner).to_sql()
        sequence = self.parse_sequence_info(
            await self._executor.execute(sql, params), name.upper(), target_owner
        )
        if sequence is None:
            return None

        self._cache.set(key, sequence)
        return sequence

    async def list_synonyms(self, owner: Optional[str] = None) -> List[OracleSynonymInfo]:
        """Return the synonyms owned by *owner*.

        Public synonyms are listed with ``owner="PUBLIC"``; see the sync
        method for why they are not folded into a schema's list.
        """
        target_owner = self._normalise_owner(owner)
        key = self._cache.key(
            IntrospectionScope.SCHEMA, schema=target_owner, extra=_SYNONYM_FAMILY
        )
        cached = self._cache.get(key)
        if cached is not None:
            return cached

        sql, params = self.synonym_list_statement(owner=target_owner).to_sql()
        synonyms = self.parse_synonyms(await self._executor.execute(sql, params))

        self._cache.set(key, synonyms)
        return synonyms

    async def get_synonym_info(
        self, name: str, owner: Optional[str] = None
    ) -> Optional[OracleSynonymInfo]:
        """Return one synonym by name, or ``None`` if it does not exist."""
        target_owner = self._normalise_owner(owner)
        key = self._cache.key(
            IntrospectionScope.SCHEMA,
            name.upper(),
            schema=target_owner,
            extra=_SYNONYM_FAMILY,
        )
        cached = self._cache.get(key)
        if cached is not None:
            return cached

        sql, params = self.synonym_info_statement(synonym_name=name, owner=target_owner).to_sql()
        synonym = self.parse_synonym_info(
            await self._executor.execute(sql, params), name.upper(), target_owner
        )
        if synonym is None:
            return None

        self._cache.set(key, synonym)
        return synonym

    async def list_packages(self, owner: Optional[str] = None) -> List[OraclePackageInfo]:
        """Return the PL/SQL package specifications owned by *owner*."""
        target_owner = self._normalise_owner(owner)
        key = self._cache.key(
            IntrospectionScope.SCHEMA, schema=target_owner, extra=_PACKAGE_FAMILY
        )
        cached = self._cache.get(key)
        if cached is not None:
            return cached

        sql, params = self.package_list_statement(owner=target_owner).to_sql()
        packages = self.parse_packages(await self._executor.execute(sql, params))

        self._cache.set(key, packages)
        return packages

    # ------------------------------------------------------------------ #
    # Table physical shape and declaration: partitions and constraints
    #
    # Same names and signatures as the sync class, awaited. See the sync
    # implementation for what each answer carries.
    # ------------------------------------------------------------------ #

    async def get_table_state(
        self, table_name: str, schema: Optional[str] = None
    ) -> TableState:
        """Read the table's kind, storage options, comment and partition scheme."""
        target_schema = self._normalise_schema(schema)
        key = self._cache.key(
            IntrospectionScope.TABLE,
            str(table_name).upper(),
            schema=target_schema,
            extra=_TABLE_STATE_FAMILY,
        )
        cached = self._cache.get(key)
        if cached is not None:
            return cached

        sql, params = self.table_state_statement(
            table_name=table_name, schema=target_schema
        ).to_sql()
        state = self.parse_table_state(
            await self._executor.execute(sql, params),
            str(table_name).upper(),
            target_schema,
        )
        partitioning = await self.get_partition_state(table_name, target_schema)
        state = replace(state, partitioning=partitioning)

        self._cache.set(key, state)
        return state

    async def get_partition_state(
        self,
        table_name: str,
        schema: Optional[str] = None,
        include_stats: bool = False,
    ) -> PartitionState:
        """Read the table's partition scheme and bounds.

        Same answer shape as the sync twin: an unpartitioned table yields a
        :class:`PartitionState` with ``scheme=None``, never ``None``.
        """
        target_schema = self._normalise_schema(schema)
        key = self._cache.key(
            IntrospectionScope.TABLE,
            str(table_name).upper(),
            schema=target_schema,
            extra=(
                _PARTITION_STATS_FAMILY
                if include_stats
                else _PARTITION_FAMILY
            ),
        )
        cached = self._cache.get(key)
        if cached is not None:
            return cached

        sql, params = self.partition_list_statement(
            table_name=table_name, schema=target_schema, include_stats=include_stats
        ).to_sql()
        partitions = self.parse_partitions(
            await self._executor.execute(sql, params),
            str(table_name).upper(),
            target_schema,
        )
        state = self.parse_partition_state(
            partitions, str(table_name).upper(), target_schema, include_stats
        )
        self._cache.set(key, state)
        return state

    async def list_index_states(
        self, table_name: str, schema: Optional[str] = None
    ) -> List[IndexState]:
        """Read every index on the table, including usability and visibility."""
        target_schema = self._normalise_schema(schema)
        key = self._cache.key(
            IntrospectionScope.INDEX,
            str(table_name).upper(),
            schema=target_schema,
            extra=_INDEX_STATE_FAMILY,
        )
        cached = self._cache.get(key)
        if cached is not None:
            return cached

        sql, params = self.index_state_statement(
            table_name=table_name, schema=target_schema
        ).to_sql()
        states = self.parse_index_states(
            await self._executor.execute(sql, params),
            str(table_name).upper(),
            target_schema,
        )
        self._cache.set(key, states)
        return states

    async def list_constraint_states(
        self, table_name: str, schema: Optional[str] = None
    ) -> List[ConstraintState]:
        """Read every constraint on the table, including its validation state."""
        target_schema = self._normalise_schema(schema)
        key = self._cache.key(
            IntrospectionScope.TABLE,
            str(table_name).upper(),
            schema=target_schema,
            extra=_CONSTRAINT_STATE_FAMILY,
        )
        cached = self._cache.get(key)
        if cached is not None:
            return cached

        sql, params = self.constraint_list_statement(
            table_name=table_name, schema=target_schema
        ).to_sql()
        states = self.parse_constraint_states(
            await self._executor.execute(sql, params),
            str(table_name).upper(),
            target_schema,
        )
        self._cache.set(key, states)
        return states

    async def list_sequence_states(
        self, schema: Optional[str] = None
    ) -> List[SequenceState]:
        """Read the sequences this schema holds, with their owning columns."""
        target_owner = self._normalise_owner(schema)
        key = self._cache.key(
            IntrospectionScope.SEQUENCE,
            schema=target_owner,
            extra=_SEQUENCE_STATE_FAMILY,
        )
        cached = self._cache.get(key)
        if cached is not None:
            return cached

        states = self.parse_sequence_states(await self.list_sequences(target_owner))
        self._cache.set(key, states)
        return states

    async def list_schemas(self) -> List[str]:
        """Read the schema (owner) names the instance exposes."""
        key = self._cache.key(
            IntrospectionScope.SCHEMA, "*", extra=_SCHEMA_LIST_FAMILY
        )
        cached = self._cache.get(key)
        if cached is not None:
            return cached

        sql, params = self.schema_list_statement().to_sql()
        names = self.parse_schema_names(await self._executor.execute(sql, params))
        self._cache.set(key, names)
        return names

    async def list_derived_objects(
        self, table_name: str, schema: Optional[str] = None
    ) -> List[DerivedObjectState]:
        """Read the objects the engine created for a declaration on this table."""
        target_schema = self._normalise_schema(schema)
        key = self._cache.key(
            IntrospectionScope.TABLE,
            str(table_name).upper(),
            schema=target_schema,
            extra=_DERIVED_OBJECT_FAMILY,
        )
        cached = self._cache.get(key)
        if cached is not None:
            return cached

        objects = [
            DerivedObjectState(
                kind="backing_index",
                name=constraint.index_name,
                owned_by=constraint.name,
                raw={
                    "constraint_type": constraint.constraint_type,
                    "constraint_name": constraint.name,
                },
            )
            for constraint in await self.list_constraints(table_name, target_schema)
            if constraint.index_name
        ]
        self._cache.set(key, objects)
        return objects

    async def item_exists(
        self,
        kind: ItemKind,
        name: str,
        schema: Optional[str] = None,
    ) -> bool:
        """Whether a shared object of this kind exists.

        Same classification and rule as the sync twin: absent kinds answer
        ``False``, answered kinds query, a kind the measured server is too old
        for answers ``False``, and an undeclared kind refuses by name.
        """
        if kind in self.ITEM_EXISTS_ABSENT:
            return False
        if kind not in self.ITEM_EXISTS_ANSWERED:
            self._refuse_item_kind(kind, "no catalogue answer is declared")
        if not self._item_kind_is_supported(kind):
            return False

        if kind == ItemKind.SCHEMA:
            return str(name).upper() in await self.list_schemas()
        if kind == ItemKind.TYPE:
            return await self.get_type_info(name, owner=schema) is not None
        if kind == ItemKind.SEQUENCE:
            return await self.get_sequence_info(name, owner=schema) is not None
        if kind == ItemKind.FUNCTION:
            return await self.get_function_info(name, owner=schema) is not None
        if kind == ItemKind.TABLE:
            sql, params = self.table_exists_statement(
                table_name=name, schema=self._normalise_schema(schema)
            ).to_sql()
            return bool(await self._executor.execute(sql, params))
        if kind == ItemKind.INDEX:
            sql, params = self.index_exists_statement(
                index_name=name, owner=self._normalise_owner(schema)
            ).to_sql()
            return bool(await self._executor.execute(sql, params))
        if kind == ItemKind.TABLESPACE:
            sql, params = self.tablespace_exists_statement(tablespace_name=name).to_sql()
            return bool(await self._executor.execute(sql, params))
        if kind == ItemKind.DOMAIN:
            sql, params = self.domain_exists_statement(
                domain_name=name, owner=self._normalise_owner(schema)
            ).to_sql()
            return bool(await self._executor.execute(sql, params))

        self._refuse_item_kind(kind, "the answer was not wired to a catalogue")

    async def list_constraints(
        self, table_name: str, schema: Optional[str] = None
    ) -> List[OracleConstraintInfo]:
        """Return the constraints declared on *table_name*."""
        target_schema = self._normalise_schema(schema)
        key = self._cache.key(
            IntrospectionScope.TABLE,
            str(table_name).upper(),
            schema=target_schema,
            extra=_CONSTRAINT_FAMILY,
        )
        cached = self._cache.get(key)
        if cached is not None:
            return cached

        sql, params = self.constraint_list_statement(
            table_name=table_name, schema=target_schema
        ).to_sql()
        constraints = self.parse_constraints(
            await self._executor.execute(sql, params),
            str(table_name).upper(),
            target_schema,
        )

        self._cache.set(key, constraints)
        return constraints

    # ------------------------------------------------------------------ #
    # Routines: standalone procedures and functions
    # ------------------------------------------------------------------ #

    async def list_procedures(
        self, owner: Optional[str] = None
    ) -> List[OracleRoutineInfo]:
        """Return the standalone procedures owned by *owner*."""
        target_owner = self._normalise_owner(owner)
        key = self._cache.key(
            IntrospectionScope.SCHEMA, schema=target_owner, extra=_PROCEDURE_FAMILY
        )
        cached = self._cache.get(key)
        if cached is not None:
            return cached

        sql, params = self.routine_list_statement(
            owner=target_owner, routine_kind="PROCEDURE"
        ).to_sql()
        procedures = self.parse_routines(await self._executor.execute(sql, params))

        self._cache.set(key, procedures)
        return procedures

    async def get_procedure_info(
        self, name: str, owner: Optional[str] = None
    ) -> Optional[OracleRoutineInfo]:
        """Return one standalone procedure by name, or ``None``."""
        target_owner = self._normalise_owner(owner)
        wanted = name.upper()
        for procedure in await self.list_procedures(target_owner):
            if procedure.name == wanted:
                return procedure
        return None

    async def list_functions(
        self, owner: Optional[str] = None
    ) -> List[OracleRoutineInfo]:
        """Return the standalone functions owned by *owner*."""
        target_owner = self._normalise_owner(owner)
        key = self._cache.key(
            IntrospectionScope.SCHEMA, schema=target_owner, extra=_FUNCTION_FAMILY
        )
        cached = self._cache.get(key)
        if cached is not None:
            return cached

        sql, params = self.routine_list_statement(
            owner=target_owner, routine_kind="FUNCTION"
        ).to_sql()
        functions = self.parse_routines(await self._executor.execute(sql, params))

        self._cache.set(key, functions)
        return functions

    async def get_function_info(
        self, name: str, owner: Optional[str] = None
    ) -> Optional[OracleRoutineInfo]:
        """Return one standalone function by name, or ``None``."""
        target_owner = self._normalise_owner(owner)
        wanted = name.upper()
        for function in await self.list_functions(target_owner):
            if function.name == wanted:
                return function
        return None

    # ------------------------------------------------------------------ #
    # Types: object types, nested tables and VARRAYs
    # ------------------------------------------------------------------ #

    async def list_types(self, owner: Optional[str] = None) -> List[OracleTypeInfo]:
        """Return the named types owned by *owner*."""
        target_owner = self._normalise_owner(owner)
        key = self._cache.key(
            IntrospectionScope.SCHEMA, schema=target_owner, extra=_TYPE_FAMILY
        )
        cached = self._cache.get(key)
        if cached is not None:
            return cached

        sql, params = self.type_list_statement(owner=target_owner).to_sql()
        types = self.parse_types(await self._executor.execute(sql, params))

        self._cache.set(key, types)
        return types

    async def get_type_info(
        self, name: str, owner: Optional[str] = None
    ) -> Optional[OracleTypeInfo]:
        """Return one named type by name, or ``None``."""
        target_owner = self._normalise_owner(owner)
        wanted = name.upper()
        for type_info in await self.list_types(target_owner):
            if type_info.name == wanted:
                return type_info
        return None
