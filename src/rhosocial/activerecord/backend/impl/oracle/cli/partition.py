# src/rhosocial/activerecord/backend/impl/oracle/cli/partition.py
"""partition subcommand - the Oracle adapter for the shared partition group.

The verbs, the request they name and the way an answer is reported belong to
:mod:`rhosocial.activerecord.backend.cli.partition`, not to this backend. What
lives here is only what Oracle answers for:

* the connection flags (this repo's ``cli.connection`` helpers),
* a :class:`Table` resolved from ``--table`` / ``--schema``,
* ``NAME=VALUE`` definitions built from Oracle's own boundary value nodes
  (:class:`OraclePartitionValue` / :class:`OraclePartitionMaxValue`),
* ``STRATEGY:KEYS[:COUNT]`` subpartition declarations,
* two Oracle-only verbs under the same group, ``interval`` and ``reference``,
  because the shared ``--interval`` flag carries a plain string while
  :class:`OracleIntervalPartitionClause` needs a typed expression, and
  ``SUBPARTITION TEMPLATE`` / reference clauses have no shared spelling at all.

``EXCHANGE PARTITION ... INCLUDING INDEXES`` gets no verb of its own: it is the
same :class:`OracleExchangePartitionStatement` node with a flag, already
reachable through ``plan/apply --op exchange --including-indexes``.
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import date, datetime
from typing import Any, Optional, TextIO

from rhosocial.activerecord.backend.cli.partition import (
    EXIT_ACTION,
    EXIT_USAGE,
    PartitionCliAdapter,
    register,
    run,
)
from rhosocial.activerecord.backend.errors import ConnectionError
from rhosocial.activerecord.backend.expression import Column
from rhosocial.activerecord.backend.expression.objects import Table
from rhosocial.activerecord.backend.expression.statements import (
    PartitionDefinitionExpression,
)
from rhosocial.activerecord.backend.suggestion import (
    PartitionStrategy,
    PartitionSubpartition,
)

from ..dialect import OracleDialect
from ..expression.query_parts.partition import (
    OracleIntervalPartitionClause,
    OraclePartitionMaxValue,
    OraclePartitionValue,
    OracleReferencePartitionClause,
)
from ..functions.datetime import numtoyminterval
from .connection import add_connection_args, create_backend

__all__ = ["OraclePartitionCliAdapter", "create_parser", "handle"]

#: The subpartition strategies Oracle can spell in ``SUBPARTITION BY``.
_SUBPARTITION_STRATEGIES = ("RANGE", "LIST", "HASH")


# ---------------------------------------------------------------------------
# Text -> expression helpers
# ---------------------------------------------------------------------------


def _table_from_text(
    dialect: OracleDialect,
    text: str,
    *,
    schema: Optional[str] = None,
) -> Table:
    """Resolve ``[owner.]table`` (plus an optional ``--schema`` override).

    Oracle's only namespace below the database is the owner, so the helper
    accepts at most one dot; ``resolve_table`` refuses ``--catalog`` before
    this is reached.

    Raises:
        ValueError: the name is empty or has more than one dot.
    """
    name = (text or "").strip()
    if not name:
        raise ValueError("table name must be a non-empty string")
    if schema is None and "." in name:
        owner, _, bare = name.partition(".")
        if not owner or not bare or "." in bare:
            raise ValueError(f"unsupported table name {text!r}: Oracle names are [owner.]table")
        schema, name = owner, bare
    return Table(dialect, name, schema_name=schema)


def _bound_value(dialect: OracleDialect, text: str) -> Any:
    """Turn one boundary value word into an Oracle value expression.

    ``MAXVALUE`` becomes :class:`OraclePartitionMaxValue`; ``NULL`` becomes a
    ``None`` value; an optionally quoted ``DATE '...'`` / ``TIMESTAMP '...'``
    becomes a Python date/datetime (so the dialect renders the typed literal);
    an integer or finite float becomes that number; anything else stays text.
    """
    word = text.strip()
    upper = word.upper()
    if upper == "MAXVALUE":
        return OraclePartitionMaxValue(dialect)
    if upper == "NULL":
        return OraclePartitionValue(dialect, None)
    if upper.startswith("DATE "):
        return OraclePartitionValue(dialect, date.fromisoformat(word[5:].strip().strip("'")))
    if upper.startswith("TIMESTAMP "):
        return OraclePartitionValue(dialect, datetime.fromisoformat(word[10:].strip().strip("'")))
    if len(word) >= 2 and word[0] == word[-1] == "'":
        return OraclePartitionValue(dialect, word[1:-1])
    try:
        return OraclePartitionValue(dialect, int(word))
    except ValueError:
        pass
    try:
        return OraclePartitionValue(dialect, float(word))
    except ValueError:
        return OraclePartitionValue(dialect, word)


def _definition(dialect: OracleDialect, text: str) -> PartitionDefinitionExpression:
    """Build ``NAME=VALUE`` / ``NAME=(VALUE, ...)`` as an Oracle definition.

    ``NAME=VALUE`` is a RANGE upper bound (``VALUES LESS THAN``);
    ``NAME=(A, B)`` is a LIST value set (``VALUES (A, B)``).
    """
    name, separator, raw = text.partition("=")
    name = name.strip()
    raw = raw.strip()
    if not separator or not name or not raw:
        raise ValueError(f"invalid definition {text!r}: expected NAME=VALUE or NAME=(VALUE, ...)")
    if raw.startswith("(") and raw.endswith(")"):
        items = [item for item in raw[1:-1].split(",") if item.strip()]
        if not items:
            raise ValueError(f"invalid definition {text!r}: the value list is empty")
        return PartitionDefinitionExpression(
            dialect,
            name=name,
            in_values=[_bound_value(dialect, item) for item in items],
        )
    return PartitionDefinitionExpression(dialect, name=name, less_than=[_bound_value(dialect, raw)])


def _subpartition(dialect: OracleDialect, text: str) -> PartitionSubpartition:
    """Parse ``STRATEGY:KEYS[:COUNT]`` into a typed subpartition declaration.

    ``KEYS`` is a comma-separated column list. The count is optional and only
    meaningful for HASH; Oracle's ``SUBPARTITION BY`` decides that when the
    clause is built.
    """
    parts = text.split(":", 2)
    if len(parts) < 2:
        raise ValueError(f"invalid subpartition {text!r}: expected STRATEGY:KEYS[:COUNT]")
    strategy_word = parts[0].strip().upper()
    if strategy_word not in _SUBPARTITION_STRATEGIES:
        raise ValueError(
            f"unsupported subpartition strategy {parts[0]!r}: expected one of "
            f"{', '.join(_SUBPARTITION_STRATEGIES)}"
        )
    keys = tuple(item.strip() for item in parts[1].split(",") if item.strip())
    count: Optional[int] = None
    if len(parts) == 3 and parts[2].strip():
        try:
            count = int(parts[2])
        except ValueError as error:
            raise ValueError(
                f"invalid subpartition count {parts[2]!r}: expected an integer"
            ) from error
        if count <= 0:
            raise ValueError("subpartition count must be a positive integer")
    if not keys and count is None:
        raise ValueError(f"invalid subpartition {text!r}: give at least one key or a count")
    return PartitionSubpartition(strategy=PartitionStrategy(strategy_word), keys=keys, count=count)


# ---------------------------------------------------------------------------
# Adapter
# ---------------------------------------------------------------------------


class OraclePartitionCliAdapter:
    """Oracle's answer to :class:`PartitionCliAdapter`.

    Connection flags come from :mod:`.connection`; the backend is the ordinary
    synchronous :class:`OracleBackend` built by ``create_backend``. The shared
    command is synchronous, so ``--async`` (which every connection parser in
    this CLI carries) is refused instead of silently ignored.
    """

    def add_connection_args(self, parser: argparse.ArgumentParser) -> None:
        """Add this repo's Oracle connection flags to *parser*."""
        add_connection_args(parser)

    def open_backend(self, args: argparse.Namespace) -> Any:
        """Connect and adapt an Oracle backend for *args*.

        Raises:
            ValueError: ``--async`` was given. The shared partition command
                executes synchronously, so an async session would never be
                awaited.
        """
        if getattr(args, "is_async", False):
            raise ValueError("partition is a synchronous command; --async is not supported")
        return create_backend(args)

    def resolve_table(self, backend: Any, args: argparse.Namespace) -> Table:
        """Resolve ``--table`` (with ``--schema``) into an expression Table.

        Raises:
            ValueError: ``--catalog`` was given. Oracle has no namespace above
                the owner, so there is nothing a catalog could select.
        """
        catalog = getattr(args, "catalog", None)
        if catalog:
            raise ValueError("Oracle has no catalog namespace; use --schema for the owner")
        return _table_from_text(
            backend.dialect,
            args.table,
            schema=getattr(args, "schema", None),
        )

    def make_definition(self, dialect: OracleDialect, text: str) -> Any:
        """Build a definition, or a Table when *text* is a bare table name.

        The shared request uses ``make_definition`` for both ``--definition``
        and ``--target``; Oracle's EXCHANGE target is a standalone Table while
        SPLIT/MERGE targets are definitions. The ``NAME=VALUE`` shape identifies
        a definition, so a bare ``[owner.]table`` becomes the Table EXCHANGE
        needs.
        """
        if "=" not in text:
            return _table_from_text(dialect, text)
        return _definition(dialect, text)

    def make_subpartition(
        self, dialect: OracleDialect, text: str
    ) -> Optional[PartitionSubpartition]:
        """Parse ``STRATEGY:KEYS[:COUNT]`` into a subpartition declaration."""
        return _subpartition(dialect, text)


_ADAPTER = OraclePartitionCliAdapter()


# ---------------------------------------------------------------------------
# Oracle-only verbs
# ---------------------------------------------------------------------------


def _add_output_arg(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--format",
        choices=("table", "json"),
        default="table",
        help="Output format (default: table)",
    )


def _register_oracle_verbs(verbs: Any, adapter: PartitionCliAdapter) -> None:
    """Add Oracle-only clause previews under the shared ``partition`` group.

    ``interval`` exists because the shared ``--interval`` flag is a plain
    string while :class:`OracleIntervalPartitionClause` requires a typed
    expression: the verb accepts ``N YEAR`` / ``N MONTH`` and builds it with
    the real ``numtoyminterval`` helper. ``reference`` renders
    :class:`OracleReferencePartitionClause`; neither clause has a shared
    spelling (``SUBPARTITION TEMPLATE`` is likewise not expressible through
    ``--subpartition``, but it is left out here rather than inventing a
    definition syntax for it).
    """
    interval = verbs.add_parser(
        "interval",
        help="Preview an Oracle INTERVAL partitioning clause",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""Examples:
  # PARTITION BY RANGE (created_at) INTERVAL (NUMTOYMINTERVAL(1, 'MONTH')) (...)
  %(prog)s --key created_at --interval "1 MONTH" --definition p0=2024-01-01

  # Interval expression as JSON
  %(prog)s --key created_at --interval "3 MONTH" --definition p0=1000 --format json
""",
    )
    interval.add_argument(
        "--key",
        action="append",
        required=True,
        metavar="COLUMN",
        help="Partition key column (repeatable; INTERVAL takes exactly one)",
    )
    interval.add_argument(
        "--interval",
        required=True,
        metavar="N YEAR|MONTH",
        help="Interval width, e.g. '1 MONTH' or '12 MONTH'",
    )
    interval.add_argument(
        "--definition",
        action="append",
        default=[],
        metavar="NAME=VALUE",
        help="Seed partition definition (repeatable; at least one is required)",
    )
    _add_output_arg(interval)
    adapter.add_connection_args(interval)

    reference = verbs.add_parser(
        "reference",
        help="Preview an Oracle REFERENCE partitioning clause",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""Examples:
  %(prog)s --constraint fk_orders_customer
""",
    )
    reference.add_argument(
        "--constraint",
        required=True,
        metavar="FK_CONSTRAINT",
        help="Foreign key constraint the child table is partitioned by",
    )
    _add_output_arg(reference)
    adapter.add_connection_args(reference)


# ---------------------------------------------------------------------------
# Entry points
# ---------------------------------------------------------------------------


def create_parser(subparsers: Any) -> None:
    """Register the ``partition`` group (and Oracle's extra verbs)."""
    register(subparsers, _ADAPTER, extra=_register_oracle_verbs)


def _parse_interval(text: str) -> Any:
    """Parse ``N YEAR`` / ``N MONTH`` and build Oracle's interval expression.

    Kept separate from the verb so the argument error is about the text the
    caller typed, not about a half-built clause.
    """
    words = text.split()
    if len(words) != 2:
        raise ValueError(f"invalid interval {text!r}: expected 'N YEAR' or 'N MONTH'")
    try:
        count = int(words[0])
    except ValueError as error:
        raise ValueError(f"invalid interval {text!r}: the width must be an integer") from error
    if count <= 0:
        raise ValueError("interval width must be a positive integer")
    unit = words[1].upper()
    if unit not in ("YEAR", "MONTH"):
        raise ValueError(f"invalid interval unit {words[1]!r}: expected YEAR or MONTH")
    return count, unit


def _render_clause(verb: str, expression: Any, fmt: str, out: TextIO) -> int:
    """Print one Oracle clause preview and return the shared success code."""
    sql, params = expression.to_sql()
    if fmt == "json":
        print(
            json.dumps({"verb": verb, "sql": sql, "params": list(params)}, indent=2),
            file=out,
        )
        return EXIT_ACTION
    print(f"{verb}: {sql.strip()}", file=out)
    if params:
        print(f"  params: {tuple(params)}", file=out)
    return EXIT_ACTION


def _run_interval(args: argparse.Namespace, out: TextIO) -> int:
    """Render ``OracleIntervalPartitionClause`` from the parsed arguments."""
    backend = _ADAPTER.open_backend(args)
    try:
        dialect = backend.dialect
        keys = [Column(dialect, name) for name in args.key]
        count, unit = _parse_interval(args.interval)
        partitions = [_definition(dialect, item) for item in args.definition]
        clause = OracleIntervalPartitionClause(
            dialect,
            keys,
            interval=numtoyminterval(dialect, count, unit),
            partitions=partitions,
        )
        return _render_clause("interval", clause, args.format, out)
    finally:
        backend.disconnect()


def _run_reference(args: argparse.Namespace, out: TextIO) -> int:
    """Render ``OracleReferencePartitionClause`` from the parsed arguments."""
    backend = _ADAPTER.open_backend(args)
    try:
        clause = OracleReferencePartitionClause(backend.dialect, args.constraint)
        return _render_clause("reference", clause, args.format, out)
    finally:
        backend.disconnect()


def handle(args: argparse.Namespace) -> int:
    """Run one ``partition`` invocation, exiting with the shared exit code."""
    try:
        if args.partition_command == "interval":
            code = _run_interval(args, sys.stdout)
        elif args.partition_command == "reference":
            code = _run_reference(args, sys.stdout)
        else:
            code = run(args, _ADAPTER)
    except (ValueError, TypeError) as error:
        print(f"partition: {error}", file=sys.stderr)
        raise SystemExit(EXIT_USAGE) from error
    except ConnectionError as error:
        print(f"partition: connection failed: {error}", file=sys.stderr)
        raise SystemExit(1) from error
    if code != EXIT_ACTION:
        raise SystemExit(code)
    return code
