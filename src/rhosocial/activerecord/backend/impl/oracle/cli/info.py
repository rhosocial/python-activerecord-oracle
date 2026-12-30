# src/rhosocial/activerecord/backend/impl/oracle/cli/info.py
"""The Oracle adapter for the shared ``info`` command.

The shared module owns the section vocabulary, the formatting, the JSON
envelope and the grouping; this file supplies only what is Oracle's: its
connection flags, its backend factory, its protocol families and vendor
protocols, and its ``--version`` flag.

No connection is opened unless one was named -- ``--named-connection``,
explicit connection flags, or an ``ORACLE_*`` environment variable. A bare
invocation reports what it can be told and marks the version simulated.
"""

from typing import Any, Dict, List, Optional, Tuple

from rhosocial.activerecord.backend.cli import info as info_cli
from rhosocial.activerecord.backend.dialect.protocols import (
    WindowFunctionSupport,
    CTESupport,
    FilterClauseSupport,
    ReturningSupport,
    UpsertSupport,
    LateralJoinSupport,
    JoinSupport,
    JSONSupport,
    ExplainSupport,
    GraphSupport,
    SetOperationSupport,
    ViewObjectSupport,
    TableObjectSupport,
    TruncateSupport,
    GeneratedColumnSupport,
    TriggerObjectSupport,
    RoutineObjectSupport,
    AdvancedGroupingSupport,
    ArraySupport,
    ILIKESupport,
    IndexObjectSupport,
    LockingSupport,
    MergeSupport,
    OrderedSetAggregationSupport,
    QualifyClauseSupport,
    NamespaceSupport,
    SequenceObjectSupport,
    TemporalTableSupport,
    StructureIntrospectionSupport,
    OperationalStatsIntrospectionSupport,
    DataProfileIntrospectionSupport,
    DdlExtractionIntrospectionSupport,
)
from rhosocial.activerecord.backend.impl.oracle.protocols.trigger_capabilities import (
    OracleTriggerSupport,
)
from rhosocial.activerecord.backend.impl.oracle.protocols.table_capabilities import (
    OracleTableSupport,
)
from rhosocial.activerecord.backend.impl.oracle.protocols.column_capabilities import (
    OracleModifyColumnSupport,
)

from .connection import (
    add_connection_args,
    add_version_arg,
    connection_named,
    resolve_connection_config_from_args,
)

#: Protocol family groups for display. The Oracle-specific group is not a
#: family here: its protocols go through :meth:`InfoAdapter.vendor_protocols`
#: and the shared command prints them under ``Oracle-specific``.
PROTOCOL_FAMILY_GROUPS: Dict[str, List[type]] = {
    "Query Features": [
        WindowFunctionSupport,
        CTESupport,
        FilterClauseSupport,
        SetOperationSupport,
        AdvancedGroupingSupport,
    ],
    "JOIN Support": [JoinSupport, LateralJoinSupport],
    "Data Types": [JSONSupport, ArraySupport],
    "DML Features": [
        ReturningSupport,
        UpsertSupport,
        MergeSupport,
        OrderedSetAggregationSupport,
    ],
    "Transaction & Locking": [LockingSupport, TemporalTableSupport],
    "Query Analysis": [ExplainSupport, GraphSupport, QualifyClauseSupport],
    "DDL - Table": [TableObjectSupport, TruncateSupport, GeneratedColumnSupport],
    "DDL - View": [ViewObjectSupport],
    "DDL - Schema & Index": [NamespaceSupport, IndexObjectSupport],
    "DDL - Sequence & Trigger": [
        SequenceObjectSupport,
        TriggerObjectSupport,
        RoutineObjectSupport,
    ],
    "String Matching": [ILIKESupport],
    # Core split introspection into four families; the panel reports each
    # family separately so a reader can tell which question Oracle answers
    # (structure, data) from the ones it declines (operational stats, DDL).
    "Introspection - Structure": [StructureIntrospectionSupport],
    "Introspection - Operational Stats": [OperationalStatsIntrospectionSupport],
    "Introspection - Data Profile": [DataProfileIntrospectionSupport],
    "Introspection - DDL Extraction": [DdlExtractionIntrospectionSupport],
}

#: Protocols this backend defines itself.
VENDOR_PROTOCOLS: List[type] = [
    OracleTriggerSupport,
    OracleTableSupport,
    OracleModifyColumnSupport,
]

#: The version the offline report describes when neither ``--version`` nor a
#: server names one. Zero keeps every version gate answering "no", the same
#: answers an unadapted dialect gives, without claiming a release nobody named.
OFFLINE_VERSION: Tuple[int, int, int] = (0, 0, 0)


class _ReportOnlyBackend:
    """A backend-shaped report source for an invocation that named no server.

    It carries what can be known without a session -- the dialect and the
    configuration -- and never opens one: the shared command calls
    ``introspect_and_adapt`` and ``get_server_version`` on whatever the adapter
    returns, and both would connect on the real backend.
    """

    def __init__(self, dialect: Any, config: Any) -> None:
        self.dialect = dialect
        self.config = config
        # The report-only path never opens a session; the shared command reads
        # the connection state as a declared member, not a dynamic attribute.
        self._connection = None

    def introspect_and_adapt(self) -> None:
        return None

    def get_server_version(self) -> Optional[Tuple[int, int, int]]:
        return None

    def disconnect(self) -> None:
        return None


def _offline_version(args: Any) -> Tuple[int, int, int]:
    """The version to describe without a server: the stated one, or the default."""
    stated = args.version
    return info_cli._parse_version(stated) if stated else OFFLINE_VERSION


def _offline_backend(args: Any) -> _ReportOnlyBackend:
    from rhosocial.activerecord.backend.impl.oracle.dialect import OracleDialect

    return _ReportOnlyBackend(
        OracleDialect(version=_offline_version(args)),
        resolve_connection_config_from_args(args),
    )


class InfoAdapter:
    """Oracle's answers to the shared info command's five questions."""

    def add_connection_args(self, parser: Any) -> None:
        add_connection_args(parser)

    def open_backend(self, args: Any) -> Any:
        if not connection_named(args):
            return _offline_backend(args)

        from rhosocial.activerecord.backend.impl.oracle.backend import OracleBackend

        backend = OracleBackend(
            connection_config=resolve_connection_config_from_args(args),
            version=_offline_version(args),
        )
        try:
            backend.connect()
            backend.introspect_and_adapt()
        except Exception:  # noqa: BLE001 -- an unreachable server is reported, not raised
            backend.disconnect()
            return _offline_backend(args)
        return backend

    def protocol_families(self) -> Dict[str, List[type]]:
        return dict(PROTOCOL_FAMILY_GROUPS)

    def vendor_protocols(self) -> List[type]:
        return list(VENDOR_PROTOCOLS)

    def version_arg(self, parser: Any) -> None:
        add_version_arg(parser)


ADAPTER = InfoAdapter()


def create_parser(subparsers: Any) -> Any:
    """Register the ``info`` command with the shared implementation."""
    return info_cli.register(subparsers, ADAPTER)


def handle(args: Any) -> int:
    """Handle the ``info`` subcommand through the shared implementation."""
    return info_cli.run(args, ADAPTER)
