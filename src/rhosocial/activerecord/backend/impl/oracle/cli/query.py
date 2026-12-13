# src/rhosocial/activerecord/backend/impl/oracle/cli/query.py
"""query subcommand - Execute SQL queries.

query requires connection arguments, output arguments, and --log-level.
"""

import argparse
import asyncio
import logging
import sys

from rhosocial.activerecord.backend.impl.oracle.backend import OracleBackend
from rhosocial.activerecord.backend.impl.oracle.backend.async_backend import AsyncOracleBackend
from rhosocial.activerecord.backend.errors import ConnectionError, QueryError
from rhosocial.activerecord.backend.options import ExecutionOptions, StatementType

from .connection import add_connection_args, resolve_connection_config_from_args
from .output import OUTPUT_CHOICES, create_provider, RICH_AVAILABLE

#: First keywords of statements Oracle runs as DDL. They produce no result set,
#: so asking the backend for rows makes it fetch from an empty cursor after the
#: statement already succeeded -- which fails with DPY-1003 and hides the success.
_DDL_KEYWORDS = frozenset({
    "CREATE", "ALTER", "DROP", "TRUNCATE", "COMMENT", "RENAME", "GRANT", "REVOKE",
})


def _statement_type(sql: str) -> StatementType:
    """Classify ``sql`` by its first keyword, skipping leading comments.

    Only DDL is singled out: ``StatementType.DDL`` tells the backend not to
    process a result set. Everything else keeps the historical DQL default.
    """
    remainder = sql.lstrip()
    while remainder:
        if remainder.startswith("--"):
            newline = remainder.find("\n")
            if newline == -1:
                return StatementType.DQL
            remainder = remainder[newline + 1:].lstrip()
        elif remainder.startswith("/*"):
            end = remainder.find("*/")
            if end == -1:
                return StatementType.DQL
            remainder = remainder[end + 2:].lstrip()
        else:
            break
    keyword = remainder.split(None, 1)[0].upper() if remainder else ""
    return StatementType.DDL if keyword in _DDL_KEYWORDS else StatementType.DQL


def create_parser(subparsers):
    """Create the query subcommand parser."""
    parser = subparsers.add_parser(
        'query',
        help='Execute SQL query',
        epilog="""Examples:
  # Query a database
  %(prog)s --host localhost --service XEPDB1 --user system --password secret "SELECT * FROM users"

  # Query using named connection
  %(prog)s --named-connection myapp.connections.prod_db "SELECT 1 FROM DUAL"

  # Execute SQL from file
  %(prog)s --host localhost --service XEPDB1 -f query.sql

  # Using environment variables for connection
  export ORACLE_HOST=localhost ORACLE_SERVICE=XEPDB1 ORACLE_USER=system ORACLE_PASSWORD=secret
  %(prog)s "SELECT 1 FROM DUAL"
""",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )

    parser.add_argument(
        '-o', '--output',
        choices=OUTPUT_CHOICES,
        default='table',
        help='Output format (default: table)',
    )

    add_connection_args(parser)

    parser.add_argument(
        '--log-level',
        default='INFO',
        help='Set logging level (e.g., DEBUG, INFO)',
    )

    parser.add_argument(
        '--rich-ascii',
        action='store_true',
        help='Use ASCII characters for rich table borders.',
    )

    parser.add_argument(
        "sql",
        nargs="?",
        default=None,
        help="SQL query to execute. If not provided, reads from --file or stdin.",
    )
    parser.add_argument(
        "-f", "--file",
        default=None,
        help="Path to a file containing SQL to execute.",
    )

    return parser


#: The standard logging level names, and the aliases the module accepts.
_LOG_LEVELS = {
    "CRITICAL": logging.CRITICAL,
    "FATAL": logging.FATAL,
    "ERROR": logging.ERROR,
    "WARNING": logging.WARNING,
    "WARN": logging.WARNING,
    "INFO": logging.INFO,
    "DEBUG": logging.DEBUG,
    "NOTSET": logging.NOTSET,
}


def handle(args):
    """Handle the query subcommand."""
    numeric_level = _LOG_LEVELS.get(args.log_level.upper())
    if not isinstance(numeric_level, int):
        raise ValueError(f"Invalid log level: {args.log_level}")

    provider = create_provider(args.output, ascii_borders=args.rich_ascii)

    if RICH_AVAILABLE:
        from rhosocial.activerecord.backend.output_rich import RichOutputProvider
        if isinstance(provider, RichOutputProvider):
            from rich.console import Console
            from rich.logging import RichHandler
            handler = RichHandler(rich_tracebacks=True, show_path=False, console=Console(stderr=True))
            logging.basicConfig(level=numeric_level, format="%(message)s", datefmt="[%X]", handlers=[handler])
        else:
            logging.basicConfig(
                level=numeric_level, format="%(asctime)s - %(levelname)s - %(message)s",
                stream=sys.stderr,
            )
    else:
        logging.basicConfig(
            level=numeric_level, format="%(asctime)s - %(levelname)s - %(message)s",
            stream=sys.stderr,
        )

    provider.display_greeting()

    sql_source = None
    if args.sql:
        sql_source = args.sql
    elif args.file:
        try:
            with open(args.file, "r", encoding="utf-8-sig") as f:
                sql_source = f.read()
        except FileNotFoundError:
            logging.error(f"Error: File not found at {args.file}")
            sys.exit(1)
    elif not sys.stdin.isatty():
        sql_source = sys.stdin.read()

    if not sql_source:
        msg = "Error: No SQL query provided. Use SQL argument, --file, or stdin."
        print(msg, file=sys.stderr)
        sys.exit(1)

    config = resolve_connection_config_from_args(args)
    kwargs = {"use_ascii": args.rich_ascii}

    if args.is_async:
        backend = AsyncOracleBackend(connection_config=config)
        asyncio.run(_execute_query_async(sql_source, backend, provider, **kwargs))
    else:
        backend = OracleBackend(connection_config=config)
        _execute_query_sync(sql_source, backend, provider, **kwargs)


def _execute_query_sync(sql_query: str, backend: OracleBackend, provider, **kwargs):
    """Execute a SQL query synchronously."""
    try:
        backend.connect()
        provider.display_query(sql_query, is_async=False)
        result = backend.execute(
            sql_query, options=ExecutionOptions(stmt_type=_statement_type(sql_query))
        )

        if not result:
            provider.display_no_result_object()
        else:
            provider.display_success(result.affected_rows, result.duration)
            if result.data:
                provider.display_results(result.data, **kwargs)
            else:
                provider.display_no_data()

    except ConnectionError as e:
        provider.display_connection_error(e)
        sys.exit(1)
    except QueryError as e:
        provider.display_query_error(e)
        sys.exit(1)
    except Exception as e:
        provider.display_unexpected_error(e, is_async=False)
        sys.exit(1)
    finally:
        if backend._connection:
            backend.disconnect()
            provider.display_disconnect(is_async=False)


async def _execute_query_async(sql_query: str, backend: AsyncOracleBackend, provider, **kwargs):
    """Execute a SQL query asynchronously."""
    try:
        await backend.connect()
        provider.display_query(sql_query, is_async=True)
        result = await backend.execute(
            sql_query, options=ExecutionOptions(stmt_type=_statement_type(sql_query))
        )

        if not result:
            provider.display_no_result_object()
        else:
            provider.display_success(result.affected_rows, result.duration)
            if result.data:
                provider.display_results(result.data, **kwargs)
            else:
                provider.display_no_data()

    except ConnectionError as e:
        provider.display_connection_error(e)
        sys.exit(1)
    except QueryError as e:
        provider.display_query_error(e)
        sys.exit(1)
    except Exception as e:
        provider.display_unexpected_error(e, is_async=True)
        sys.exit(1)
    finally:
        if backend._connection:
            await backend.disconnect()
            provider.display_disconnect(is_async=True)
