# src/rhosocial/activerecord/backend/impl/oracle/backend/backend.py
"""
Oracle-specific implementation of the StorageBackend.

This module provides the concrete implementation for interacting with Oracle databases,
handling connections, queries, transactions, and type adaptations tailored for Oracle's
specific behaviors and SQL dialect.
"""
import datetime
import logging
import threading
from typing import List, Optional, Tuple, Type

import oracledb
from oracledb.exceptions import Error as OracleError

from rhosocial.activerecord.backend.base import (
    StorageBackend,
    ensure_reconnect_allowed,
)
from rhosocial.activerecord.backend.errors import (
    ConnectionError,
    DatabaseError,
    QueryError,
    TransactionError,
)
from rhosocial.activerecord.backend.explain import SyncExplainBackendMixin
from rhosocial.activerecord.backend.result import QueryResult
from rhosocial.activerecord.backend.options import ExecutionOptions
from rhosocial.activerecord.backend.schema import StatementType
from rhosocial.activerecord.backend.base.execution_logging import (
    log_batch_start,
    log_batch_summary,
    log_execution_error,
    log_execution_start,
    log_execution_summary,
)
from rhosocial.activerecord.backend.base.operations import execution_log_context
from rhosocial.activerecord.backend.expression import bases
from rhosocial.activerecord.backend.introspection.backend_mixin import IntrospectorBackendMixin
from rhosocial.activerecord.logging.redaction import unwrap_sensitive
from ..config import OracleConnectionConfig
from ..dialect import OracleDialect
from ..error_mapping import map_oracle_error
from ..transaction import OracleTransactionManager
from ..mixins import OracleBackendMixin, OracleConcurrencyMixin
from ..protocols.driver_values import Readable
from .._scan import (
    PLSQL_BLOCK_CLOSERS,
    PLSQL_BLOCK_OPENERS,
    PLSQL_PUNCT,
    PLSQL_WORD,
    iter_plsql_tokens,
)
from ..version import (
    VERSION_FULL_QUERY,
    VERSION_QUERY,
    normalize_version,
    parse_version_row,
    product_name_from_row,
    ru_from_version_full,
    select_version_row,
)


def _is_numeric_python_type(python_type: Optional[Type]) -> bool:
    """Return True for Python types that map cleanly to a numeric Oracle column."""
    if python_type is None:
        return False
    try:
        from uuid import UUID
    except ImportError:
        UUID = None
    if UUID is not None and python_type is UUID:
        return False
    try:
        from decimal import Decimal
        if python_type is Decimal:
            return True
    except ImportError:
        pass
    if python_type in (int, float, bool):
        return True
    return False


class OracleBackend(
    IntrospectorBackendMixin,
    OracleConcurrencyMixin,
    OracleBackendMixin,
    SyncExplainBackendMixin,
    StorageBackend,
):
    """Oracle-specific backend implementation."""

    def __init__(self, **kwargs):
        """Initialize Oracle backend with connection configuration.

        Args:
            version: Expected Oracle server version tuple (major, minor, patch).
                    Used for dialect and type adapter initialization.
                    Defaults to **None**, meaning "not stated and not yet
                    measured". Can be passed as 'version' in kwargs.
        """
        # Extract version from kwargs if provided
        version = kwargs.pop('version', None)
        version_full = kwargs.pop('version_full', None)
        ru_version = kwargs.pop('ru_version', None)

        # Ensure we have proper Oracle configuration
        connection_config = kwargs.get('connection_config')

        if connection_config is None:
            # Extract Oracle-specific parameters from kwargs
            config_params = {}
            oracle_specific_params = [
                'host', 'port', 'database', 'username', 'password',
                'service_name', 'sid', 'dsn', 'mode',
                'encoding', 'nencoding', 'edition',
                'pool_min', 'pool_max', 'pool_increment', 'pool_get_timeout',
                'stmtcachesize', 'prefetchrows', 'arraysize',
                'threaded', 'events',
                'ssl_ca', 'ssl_cert', 'ssl_key', 'ssl_mode',
                'ssl_ciphers', 'ssl_verify_cert',
                'protocol', 'wallet_location', 'wallet_password',
                'ssl_server_dn_match', 'ssl_server_cert_dn',
                'log_queries', 'log_level',
            ]

            for param in oracle_specific_params:
                if param in kwargs:
                    config_params[param] = kwargs[param]

            # Set defaults if not provided
            if 'port' not in config_params:
                config_params['port'] = 1521
            if 'host' not in config_params:
                config_params['host'] = 'localhost'

            kwargs['connection_config'] = OracleConnectionConfig(**config_params)

        super().__init__(**kwargs)

        # Serialises connect/disconnect/reconnect/ping.  Re-entrant because
        # connect() closes a previous session through disconnect(), and
        # _reconnect() is reached from ping() while it already holds the lock.
        self._connection_lock = threading.RLock()

        # Store the expected Oracle server version. ``None`` when the caller did
        # not state one, which is the only honest value for a version that has
        # not been measured: the previous ``or (19, 0, 0)`` answered "19c" for
        # every backend that had not yet talked to its server, and a version gate
        # reading that answered "too old" for a server nobody had asked. ``None``
        # leaves the dialect unadapted instead, and an unadapted dialect's
        # ``.version`` raises ``DialectNotAdaptedException`` - so the gates
        # refuse rather than guess, until :meth:`get_server_version` has a real
        # number. See ``version.py`` for the measurements behind that.
        self._version = version
        self._version_full = normalize_version(version_full, minimum_length=2) or None
        self._ru_version = (
            ru_version if ru_version is not None else ru_from_version_full(self._version_full)
        )
        # Cached column type info from cursor.description for adapt_row_types
        self._current_column_types = None
        # RETURNING INTO target table and the column type cache it feeds.
        self._current_returning_table: Optional[str] = None
        self._oracle_data_type_cache: dict = {}
        # Initialize Oracle-specific components (lazy load dialect)
        self._dialect = None
        # Initialize transaction manager with connection (will be set when connected)
        self._transaction_manager = OracleTransactionManager(self, self.logger)

        # Register Oracle-specific type adapters
        self._register_oracle_adapters()

        self.log(logging.INFO, f"OracleBackend initialized for version {self._version}")

    def _create_introspector(self):
        """Create an Oracle introspector."""
        from ..introspection import OracleIntrospector
        from ..introspection.executor import OracleIntrospectorExecutor
        return OracleIntrospector(self, OracleIntrospectorExecutor(self))

    def introspect_and_adapt(self) -> None:
        """Introspect backend and adapt to actual server capabilities."""
        if not self._connection:
            self.connect()
        previous_version = self._version
        previous_version_full = self._version_full
        previous_ru_version = self._ru_version
        previous_dialect = self._dialect
        actual_version = self.get_server_version()
        actual_version_full = self._version_full
        if actual_version_full is None:
            actual_version_full = self.get_server_version_full()
        actual_ru_version = self._ru_version
        if actual_ru_version is None and actual_version_full is not None:
            actual_ru_version = ru_from_version_full(actual_version_full)
        dialect_version = previous_dialect._version if previous_dialect is not None else None
        dialect_version_full = (
            previous_dialect.version_full if previous_dialect is not None else None
        )
        dialect_ru_version = (
            previous_dialect.ru_version if previous_dialect is not None else None
        )
        if (
            previous_version != actual_version
            or previous_version_full != actual_version_full
            or previous_ru_version != actual_ru_version
            or previous_dialect is None
            or dialect_version != actual_version
            or dialect_version_full != actual_version_full
            or dialect_ru_version != actual_ru_version
        ):
            self._version = actual_version
            self._version_full = actual_version_full
            self._ru_version = actual_ru_version
            self._dialect = OracleDialect(
                actual_version,
                version_full=actual_version_full,
                ru_version=actual_ru_version,
            )
            self._register_oracle_adapters()
            self.log(
                logging.INFO if actual_version is not None else logging.WARNING,
                f"Adapted to Oracle server version {actual_version}"
                if actual_version is not None
                else (
                    "Adapted to an Oracle server whose version could not be "
                    "read; the dialect is unadapted and every version-gated "
                    "feature will refuse rather than assume one"
                ),
            )

    @property
    def dialect(self) -> OracleDialect:
        """Get Oracle SQL dialect."""
        if self._dialect is None:
            self._dialect = OracleDialect(
                self._version,
                version_full=self._version_full,
                ru_version=self._ru_version,
            )
        return self._dialect

    @property
    def transaction_manager(self) -> OracleTransactionManager:
        """Get the transaction manager, creating it on demand.

        ``disconnect()`` discards the manager together with the connection it
        belonged to, so a backend that reconnects starts a clean transaction
        instead of inheriting a dead session's state.
        """
        if self._transaction_manager is None:
            self._transaction_manager = OracleTransactionManager(self, self.logger)
        return self._transaction_manager

    def _handle_error(self, error: Exception) -> None:
        """Handle Oracle-specific errors.

        Recognition order follows the error taxonomy contract: the ORA number
        (structured on the exception or parsed from the message), then the
        driver exception class, then message text. See ``error_mapping.py``.

        Framework errors are never translated here: they are contract
        outcomes, not driver failures, so the first line re-raises them
        unchanged. This keeps the hook safe for legacy callers that dispatch
        every exception through it.
        """
        if isinstance(error, DatabaseError):
            raise error
        error_msg = str(error)
        mapping = map_oracle_error(error)
        if mapping is None:
            self.log(logging.DEBUG, f"Unexpected error (will re-raise): {error_msg}")
            raise error
        self.log(logging.DEBUG, f"{mapping.log_label} (will re-raise): {error_msg}")
        raise mapping.error from error

    def connect(self):
        """Establish connection to Oracle database.

        Idempotent: if the backend already holds an open connection, the
        existing connection is closed before opening a new one. Without this
        guard, repeated ``connect()`` calls would silently drop the reference
        to the previous ``oracledb.Connection`` object, leaving the database
        session orphaned on the server and contributing to dispatcher/session
        exhaustion (ORA-12516 / DPY-6005) during long test runs.

        Raises:
            ConnectionLostError: if a transaction owns the current connection.
                Replacing it would split the caller's work across two sessions.
        """
        with self._connection_lock:
            ensure_reconnect_allowed(self, "connect")
            try:
                if self._connection is not None:
                    # Already connected — close the previous session first so the
                    # server-side dispatcher slot is released before we consume a
                    # new one.
                    try:
                        self.log(
                            logging.DEBUG,
                            "connect() called on an already-open backend; "
                            "closing previous connection first.",
                        )
                        self.disconnect()
                    except Exception as e:
                        self.log(logging.WARNING, f"Error closing previous connection: {e}")

                # Create DSN
                config = self.config
                dsn = config.get_dsn() if isinstance(config, OracleConnectionConfig) else None
                if not dsn:
                    dsn = f"{config.host}:{config.port}/{config.database}"

                # Prepare connection parameters
                conn_params = {
                    'user': config.username,
                    'password': config.password,
                    'dsn': dsn,
                }

                # Add optional parameters (note: oracledb 3.0+ thin mode doesn't support encoding)
                if isinstance(config, OracleConnectionConfig):
                    if config.edition:
                        conn_params['edition'] = config.edition
                    conn_params['stmtcachesize'] = config.stmtcachesize

                # Add TLS parameters (protocol, wallet, ssl_context, ...)
                conn_params.update(self.config.get_ssl_connection_params())

                # Handle connection mode (SYSDBA, SYSOPER, etc.)
                if isinstance(config, OracleConnectionConfig) and config.mode:
                    mode_map = {
                        'SYSDBA': oracledb.SYSDBA,
                        'SYSOPER': oracledb.SYSOPER,
                        'SYSASM': oracledb.SYSASM,
                        'SYSBKP': oracledb.SYSBKP,
                        'SYSDGD': oracledb.SYSDGD,
                        'SYSKMT': oracledb.SYSKMT,
                        'SYSRAC': oracledb.SYSRAC,
                    }
                    conn_params['mode'] = mode_map.get(config.mode.upper())

                self._connection = oracledb.connect(**conn_params)

                # Set NLS date format to match ISO format for datetime string binding
                cursor = self._connection.cursor()
                cursor.execute("ALTER SESSION SET NLS_DATE_FORMAT = 'YYYY-MM-DD HH24:MI:SS'")
                cursor.execute("ALTER SESSION SET NLS_TIMESTAMP_FORMAT = 'YYYY-MM-DD HH24:MI:SS.FF'")
                cursor.execute("ALTER SESSION SET NLS_TIMESTAMP_TZ_FORMAT = 'YYYY-MM-DD HH24:MI:SS.FF TZH:TZM'")
                cursor.close()

                self.log(
                    logging.INFO,
                    f"Connected to Oracle database: {dsn}"
                )
            except OracleError as e:
                self.log(
                    logging.DEBUG,
                    f"Failed to connect to Oracle database (will re-raise): {str(e)}",
                )
                raise ConnectionError(f"Failed to connect to Oracle: {str(e)}") from e

    def disconnect(self):
        """Close connection to Oracle database.

        An active transaction is rolled back first.  Whatever happens to that
        rollback (it typically fails when the session already died), the
        connection object and the transaction manager are cleared in
        ``finally``: keeping a dead connection installed would let the next
        statement silently run outside the caller's transaction.
        """
        with self._connection_lock:
            connection = self._connection
            manager = self._transaction_manager
            if connection is None:
                self._connection = None
                self._cursor = None
                self._transaction_manager = None
                self.log(logging.DEBUG, "Disconnect called on already closed connection")
                return

            self.log(logging.INFO, "Disconnecting from Oracle database")
            try:
                # Rollback any active transaction while the connection is still
                # installed: the manager reads it from the backend.
                if manager is not None and manager.is_active:
                    self.log(logging.WARNING, "Active transaction detected during disconnect, rolling back")
                    try:
                        manager.rollback()
                    except Exception as exc:  # noqa: BLE001 - the close must still run
                        self.log(
                            logging.WARNING,
                            f"Rollback during disconnect failed; the transaction outcome is "
                            f"unknown and the manager is discarded: {exc}",
                        )

                connection.close()
                self.log(logging.INFO, "Disconnected from Oracle database")
            except OracleError as e:
                self.log(logging.WARNING, f"Error during disconnection (ignored): {str(e)}")
            finally:
                self._connection = None
                self._cursor = None
                self._transaction_manager = None


    def _close_cursor_quietly(self, cursor) -> None:
        """Close a cursor without letting a close failure mask the real error.

        Cursors are closed from ``finally`` blocks, so an exception raised by
        ``close()`` would replace the exception the caller is about to see.
        Closing is therefore best-effort: a failure is logged at DEBUG and
        never re-raised.
        """
        if cursor is None:
            return
        try:
            cursor.close()
        except Exception as exc:
            self.log(
                logging.DEBUG,
                f"Cursor close failed (original error unaffected): {exc}",
            )

    def _handle_auto_commit(self) -> None:
        """Issue an explicit COMMIT on the connection when not in a transaction.

        Oracle thin-mode connections start with autocommit disabled, so DML
        statements without an enclosing transaction accumulate in the
        session's transaction and are rolled back the moment the connection
        is closed (e.g. when a Worker process exits).  Issuing ``COMMIT``
        here mirrors the auto-commit contract used by other backends.

        A failed commit is *not* swallowed: the DML has already run and the
        result is about to be returned, so a caller that saw success while the
        commit failed would lose the change when the connection closed. The
        failure is raised as :class:`TransactionError` with the driver error as
        its cause.
        """
        if self._connection is None:
            return
        try:
            self._connection.commit()
        except Exception as exc:
            raise TransactionError(f"Auto-commit failed: {exc}") from exc

    def _get_cursor(self):
        """Get a database cursor, ensuring connection is active."""
        if not self._connection:
            self.log(logging.DEBUG, "No connection, connecting...")
            self.connect()

        return self._connection.cursor()

    def _convert_placeholders_to_oracle(self, sql: str, params: Optional[Tuple]) -> Tuple[str, Optional[Tuple]]:
        """
        Convert ? placeholders to Oracle :N format and handle datetime type conversion.

        This is done at the final execution step because only then do we know
        the total number and order of placeholders.

        For datetime parameters, we need to use cursor.var() with DB_TYPE_TIMESTAMP_TZ
        to preserve microseconds and timezone information.

        Args:
            sql: SQL string with ? placeholders
            params: Parameter tuple

        Returns:
            Tuple of (oracle_sql, converted_params)
        """
        if not sql or '?' not in sql:
            # Even if no placeholder conversion needed, still convert datetime params
            if params:
                converted_params = self._convert_datetime_params(params)
                return sql, converted_params
            return sql, params

        result_parts = []
        placeholder_count = 0
        i = 0
        in_string = False
        string_char = None

        while i < len(sql):
            char = sql[i]

            # Track string literals to avoid replacing ? inside strings
            if char in ("'", '"') and (i == 0 or sql[i-1] != '\\'):
                if not in_string:
                    in_string = True
                    string_char = char
                elif char == string_char:
                    in_string = False
                    string_char = None

            if char == '?' and not in_string:
                placeholder_count += 1
                result_parts.append(f':{placeholder_count}')
            else:
                result_parts.append(char)

            i += 1

        # Convert datetime parameters to preserve microseconds
        converted_params = self._convert_datetime_params(params) if params else None

        return ''.join(result_parts), converted_params

    def _convert_datetime_params(self, params: Tuple) -> Tuple:
        """
        Convert non-basic types to Oracle-compatible values.

        ``datetime`` is bound as-is: oracledb binds a Python ``datetime`` to
        ``DATE``, ``TIMESTAMP`` and ``TIMESTAMP WITH TIME ZONE`` natively,
        truncating microseconds for ``DATE`` and keeping them (and the UTC
        offset) for the timestamp types.  Formatting it to text instead broke
        ``DATE`` columns (ORA-01830: ``DATE`` has no fractional seconds) and
        dropped the UTC offset of ``TIMESTAMP WITH TIME ZONE`` binds.

        Types like time, dict, list, UUID and Decimal must still be serialized
        to driver-compatible values (Oracle has no ``TIME`` column type).
        """
        from datetime import datetime, time
        from decimal import Decimal
        from uuid import UUID
        import json

        converted = []
        try:
            for param in params:
                if isinstance(param, bool):
                    converted.append(1 if param else 0)
                elif isinstance(param, datetime):
                    converted.append(param)
                elif isinstance(param, time):
                    converted.append(param.strftime('%H:%M:%S'))
                elif isinstance(param, (dict, list)):
                    converted.append(json.dumps(param))
                elif isinstance(param, UUID):
                    converted.append(str(param))
                elif isinstance(param, Decimal):
                    converted.append(float(param))
                elif param is not None and not isinstance(param, (str, int, float, bytes)):
                    converted.append(str(param))
                else:
                    converted.append(param)
            return tuple(converted)
        finally:
            pass

    def _coerce_datetime_for_text_columns(self, options) -> dict:
        """Serialize ``datetime`` values whose target column is a text carrier.

        Oracle binds a Python ``datetime`` natively as ``TIMESTAMP`` -- the right
        behaviour for a native ``TIMESTAMP`` column, and the reason the datetime
        adapter passes the value through unchanged. A field declared with
        ``UseSqlType(TextType())`` is a CLOB instead, and a TIMESTAMP bind cannot
        go into a CLOB (ORA-00932). The core selects its adapter by Python type
        only, so it cannot see that declaration; the backend can see the column's
        real type, and does the serialization here. Native timestamp columns are
        left alone.
        """
        data = options.data
        datetime_keys = [
            key
            for key, value in data.items()
            if isinstance(value, datetime.datetime)
            and not isinstance(value, bases.BaseExpression)
        ]
        if not datetime_keys:
            return data
        table = f"{options.schema_name}.{options.table}" if options.schema_name else options.table
        coerced = dict(data)
        for key in datetime_keys:
            declared = self._lookup_oracle_data_type(table, str(key)) or ""
            if any(carrier in declared for carrier in ("CLOB", "VARCHAR", "NVARCHAR", "LONG")):
                coerced[key] = data[key].isoformat()
        return coerced

    def adapt_row_types(self, row_dict, column_adapters):
        row_dict = {
            col_name: value.read() if isinstance(value, Readable) else value
            for col_name, value in row_dict.items()
        }
        # Oracle CHAR/NCHAR pads values with spaces. Strip trailing spaces.
        col_types = self._current_column_types
        if col_types is not None:
            for col_name, value in list(row_dict.items()):
                if value is not None and isinstance(value, str):
                    db_type = col_types.get(col_name)
                    if db_type in (oracledb.DB_TYPE_CHAR, oracledb.DB_TYPE_NCHAR):
                        row_dict[col_name] = value.rstrip()
        return super().adapt_row_types(row_dict, column_adapters)

    def _set_input_sizes_for_params(self, cursor, params) -> None:
        """Declare the bind type a value needs, where the default would lose it.

        Two values need one:

        * a long string is bound as CLOB, so it is not truncated at the driver's
          4000-byte inline limit;
        * a ``datetime`` is bound as ``TIMESTAMP`` -- left to the default the
          driver sends a ``DATE``, which Oracle stores with whole seconds and
          silently drops the microseconds (measured: a bound ``datetime`` with
          ````.123456`` reads back without it, while the same instant inserted
          through ``TO_TIMESTAMP`` keeps it). An aware value is bound as
          ``TIMESTAMP WITH TIME ZONE`` so its offset is carried rather than
          converted to the session's.
        """
        if not params:
            return
        sizes = []
        for param in params:
            if isinstance(param, datetime.datetime):
                sizes.append(
                    oracledb.DB_TYPE_TIMESTAMP_TZ
                    if param.tzinfo is not None
                    else oracledb.DB_TYPE_TIMESTAMP
                )
            elif isinstance(param, str) and len(param.encode("utf-8")) > 4000:
                sizes.append(oracledb.DB_TYPE_CLOB)
            else:
                sizes.append(None)
        if any(size is not None for size in sizes):
            cursor.setinputsizes(*sizes)

    def _execute_explain_plan(
        self,
        parts: Tuple[str, str],
        params: Optional[Tuple],
    ) -> "QueryResult":
        """Run EXPLAIN PLAN, read PLAN_TABLE, and forget the temporary plan."""
        from rhosocial.activerecord.backend.options import (
            ExecutionOptions,
            StatementType,
        )
        from ..mixins.explain import PLAN_TABLE_QUERY

        explain_sql, statement_id = parts
        self.execute(
            explain_sql,
            params,
            options=ExecutionOptions(
                stmt_type=StatementType.EXPLAIN, process_result_set=False
            ),
        )
        return self.execute(
            PLAN_TABLE_QUERY,
            (statement_id,),
            options=ExecutionOptions(
                stmt_type=StatementType.DQL, process_result_set=True
            ),
        )

    def execute(
        self, sql: str, params: Optional[Tuple] = None, *,
        options: Optional[ExecutionOptions] = None, **kwargs
    ) -> QueryResult:
        """Execute a SQL statement with optional parameters.

        Args:
            sql: SQL string with ? placeholders
            params: Parameter tuple
            options: ExecutionOptions. When omitted, defaults to a DDL
                statement type (matching the core ExecutionMixin contract),
                so callers may invoke ``execute(sql, params)`` without
                specifying ``options`` for simple DDL/DML statements.

        Returns:
            QueryResult with execution results
        """
        from rhosocial.activerecord.backend.options import ExecutionOptions, StatementType
        from ..mixins.explain import explain_plan_parts

        plan_parts = explain_plan_parts(sql)
        if plan_parts is not None:
            return self._execute_explain_plan(plan_parts, params)

        if options is None:
            options = ExecutionOptions(stmt_type=StatementType.DDL)

        params = unwrap_sensitive(params)
        log_execution_start(self, sql, params, options)

        cursor = None
        start_time = datetime.datetime.now()

        try:
            cursor = self._get_cursor()

            # Convert ? placeholders to Oracle :N format at the final step
            oracle_sql, oracle_params = self._convert_placeholders_to_oracle(sql, params)

            if oracle_params:
                self._set_input_sizes_for_params(cursor, oracle_params)
                cursor.execute(oracle_sql, oracle_params)
            else:
                cursor.execute(oracle_sql)

            duration = (datetime.datetime.now() - start_time).total_seconds()

            # Determine if result set should be processed. An explicit request
            # wins; otherwise a produced result set is processed even when the
            # statement type is not DQL, matching the core execute contract.
            if options.process_result_set is not None:
                is_select = options.process_result_set
            else:
                is_select = (
                    options.stmt_type in (StatementType.DQL, StatementType.SELECT)
                    or cursor.description is not None
                )

            # A statement classified as a query may still return no result set:
            # an anonymous PL/SQL block, or DML sent through the generic query
            # command. Fetching rows from it raises DPY-1003 and -- because the
            # exception skips the auto-commit below -- rolls the statement back.
            is_select = is_select and cursor.description is not None

            # Oracle returns uppercase column names, but column_adapters and column_mapping
            # use lowercase keys (Python field names). We need to remap them.
            column_adapters = options.column_adapters if options else None
            column_mapping = options.column_mapping if options else None

            if is_select and cursor.description:
                # Get actual column names from Oracle (uppercase)
                oracle_columns = [desc[0] for desc in cursor.description]

                # Remap column_adapters keys from lowercase to uppercase
                if column_adapters:
                    remapped_adapters = {}
                    for col_name in oracle_columns:
                        lower_name = col_name.lower()
                        if lower_name in column_adapters:
                            remapped_adapters[col_name] = column_adapters[lower_name]
                    column_adapters = remapped_adapters

                # Create column_mapping that maps uppercase Oracle column names to lowercase Python field names
                # The original column_mapping is {lowercase_db_col: lowercase_field_name}
                # We need {uppercase_oracle_col: lowercase_field_name}
                if column_mapping:
                    remapped_mapping = {}
                    for col_name in oracle_columns:
                        lower_name = col_name.lower()
                        if lower_name in column_mapping:
                            remapped_mapping[col_name] = column_mapping[lower_name]
                        else:
                            # If not in mapping, use lowercase column name as field name
                            remapped_mapping[col_name] = lower_name
                    column_mapping = remapped_mapping
                else:
                    # If no column_mapping provided, create a default one that maps uppercase to lowercase
                    column_mapping = {col: col.lower() for col in oracle_columns}

            # Store column type info for adapt_row_types to handle Oracle-specific behaviors
            # (empty string → NULL, CHAR padding)
            self._current_column_types = {
                desc[0].strip('"'): desc[1] for desc in cursor.description
            } if is_select and cursor.description else None

            # Process result set using parent's method for type adaptation
            try:
                data = self._process_result_set(cursor, is_select, column_adapters, column_mapping)
            finally:
                self._current_column_types = None

            log_execution_summary(
                self, options.stmt_type, sql, cursor, data, duration, options
            )

            result = QueryResult(
                affected_rows=cursor.rowcount,
                data=data,
                duration=duration,
                last_insert_id=None  # Oracle uses sequences, not auto-increment
            )

            # Apply auto-commit semantics consistent with the core
            # ExecutionMixin contract (line 118 of base/execution.py).
            # Without this, INSERT/UPDATE/DELETE issued outside explicit
            # transactions against `pool.connection()` contexts would
            # never be persisted to other connection-scoped reads,
            # leading to data visibility bugs (see testsuite
            # basic/connection/test_active_record_crud.py).
            self._handle_auto_commit_if_needed()

            return result

        except Exception as e:
            log_execution_error(self, e, options)
            # Framework errors are contract outcomes and pass through
            # unchanged; only genuine driver failures are translated.
            if isinstance(e, DatabaseError):
                raise
            if isinstance(e, OracleError):
                self._handle_error(e)
            # Unknown non-driver errors are not suitable for QueryError:
            # rewriting them would mislabel the phase that actually failed.
            raise
        finally:
            self._close_cursor_quietly(cursor)

    def execute_many(
        self,
        sql: str,
        params_list: List[Tuple],
        *,
        options: Optional[ExecutionOptions] = None,
    ) -> QueryResult:
        """Execute the same SQL statement multiple times with different parameters."""
        if options is None:
            options = ExecutionOptions(stmt_type=StatementType.DML)

        params_list = [unwrap_sensitive(params) for params in params_list]
        log_batch_start(self, sql, params_list, options)

        if not self._connection:
            self.connect()

        cursor = None
        start_time = datetime.datetime.now()

        try:
            cursor = self._get_cursor()

            # Convert ? placeholders to Oracle :N format (same as execute)
            oracle_sql, _ = self._convert_placeholders_to_oracle(sql, ())

            affected_rows = 0
            for params in params_list:
                cursor.execute(oracle_sql, params)
                affected_rows += cursor.rowcount

            duration = (datetime.datetime.now() - start_time).total_seconds()

            log_batch_summary(
                self, sql, params_list, affected_rows, duration, options
            )

            # Same auto-commit contract as ``execute``: a batch that ran
            # outside an explicit transaction must be committed before the
            # result is returned, or it is lost when the connection closes.
            self._handle_auto_commit_if_needed()

            return QueryResult(
                affected_rows=affected_rows,
                data=None,
                duration=duration
            )

        except Exception as e:
            log_execution_error(self, e, options)
            if isinstance(e, DatabaseError):
                raise
            if isinstance(e, OracleError):
                self._handle_error(e)
            raise
        finally:
            self._close_cursor_quietly(cursor)

    def get_cached_server_version(self) -> Optional[Tuple[int, int, int]]:
        """The version this backend already knows, without a round trip.

        ``_version`` is the version the constructor was told or
        :meth:`get_server_version` measured, so it is the cache the core's
        default implementation would read from ``_server_version_cache`` --
        which nothing in this backend writes. Introspection reads it indirectly
        through ``introspector.server_version``: a status surface must be able
        to report the version the backend has, and "unknown" only when it has
        none.
        """
        return self._version

    def get_server_version(self) -> Optional[Tuple[int, int, int]]:
        """Read the server's own release version.

        Which row this takes is decided by
        :func:`~..version.select_version_row` and nothing else — **no product
        name is matched**. ``PRODUCT`` was ``'Oracle Database 21c Express
        Edition '`` on the 21c server and ``'Oracle AI Database 26ai Free'`` on
        the 23.0 line (both measured), so a ``PRODUCT LIKE 'Oracle Database%'``
        filter stopped finding the database the moment Oracle rebranded it and
        every version gate in the backend fell through to its fallback. The
        product string is still selected, and still logged, so a future rename is
        visible in the log rather than silent — it is simply never a condition.

        Returns ``None`` when the version genuinely cannot be read. There is
        deliberately no numeric default: the previous ``(19, 0, 0)`` was a claim
        that the server was 19c, it made every gate above 19 answer "too old",
        and it was indistinguishable from a version that had actually been
        measured. ``None`` clears ``self._version``, which leaves the dialect
        unadapted, and an unadapted dialect's ``.version`` raises
        ``DialectNotAdaptedException`` — so no gate can act on a version nobody
        measured.
        """
        if not self._connection:
            self.connect()

        cursor = None
        try:
            cursor = self._get_cursor()
            product: Optional[str] = None
            try:
                cursor.execute(VERSION_FULL_QUERY)
                rows = cursor.fetchall()
                row = select_version_row(rows)
                base, version_full = parse_version_row(row)
                product = product_name_from_row(row)
            except Exception:
                cursor.close()
                cursor = self._get_cursor()
                cursor.execute(VERSION_QUERY)
                rows = cursor.fetchall()
                row = select_version_row(rows)
                base, version_full = parse_version_row(row)
            base = normalize_version(base)[:3]
            if not base:
                raise ValueError(
                    "Oracle PRODUCT_COMPONENT_VERSION returned no row whose "
                    "VERSION is a dotted number"
                )
            self._version_full = version_full
            self._ru_version = ru_from_version_full(version_full)
            self._version = base
            self.log(
                logging.INFO,
                f"Oracle server version: {base} (product "
                f"{product if product else 'not reported by this query'}"
                f", full {version_full if version_full else 'not reported'})",
            )
            return base
        except Exception as e:
            self.log(
                logging.ERROR,
                f"Could not determine the Oracle server version: {e}. The "
                f"version is left UNKNOWN rather than assumed: every "
                f"version-gated feature in this backend will now refuse "
                f"(DialectNotAdaptedException) instead of answering on a "
                f"number that was never measured. Previously this path "
                f"reported (19, 0, 0), which answered \"too old\" for every "
                f"21c+ feature on a server of any version.",
            )
            self._version = None
            self._version_full = None
            self._ru_version = None
            return None
        finally:
            self._close_cursor_quietly(cursor)

    def get_server_version_full(self) -> Optional[Tuple[int, ...]]:
        """Return the full Oracle version, including the RU when available.

        ``None`` here means "not known", which is a different answer from a
        three-component base version: the full string carries the release update,
        and on the 23.0 line its second component is the number that separates a
        23ai server from a 26ai one (see
        :func:`~..version.ru_from_version_full`).
        """
        if self._version_full is not None:
            return self._version_full
        self.get_server_version()
        return self._version_full

    def ping(self, reconnect: bool = True) -> bool:
        """Ping the Oracle server to check if the connection is alive.

        A dead session is only replaced when no transaction owns it: the
        transaction's uncommitted work lives in that session, and swapping in
        a fresh connection would leave the manager active over a session that
        no longer holds it.

        Raises:
            ConnectionLostError: if a reconnect is needed while a transaction
                is active. Roll the transaction back or abort it first.
        """
        with self._connection_lock:
            if not self._connection:
                self.log(logging.DEBUG, "No active connection during ping")
                if not reconnect:
                    return False
                ensure_reconnect_allowed(self, "ping")
                try:
                    self.log(logging.INFO, "Reconnecting during ping")
                    self.connect()
                    return True
                except ConnectionError as e:
                    self.log(logging.WARNING, f"Reconnection failed during ping: {str(e)}")
                    return False

            try:
                self.log(logging.DEBUG, "Testing the connection with a liveness probe")
                cursor = self._connection.cursor()
                try:
                    cursor.execute("SELECT 1 FROM DUAL")
                    cursor.fetchone()
                finally:
                    cursor.close()
                return True
            except OracleError as e:
                self.log(logging.WARNING, f"Oracle connection ping failed: {str(e)}")
                if not reconnect:
                    return False
                # Raises ConnectionLostError instead of returning False when a
                # transaction owns the connection.
                if self._reconnect():
                    return True
                self.log(logging.WARNING, "Reconnection failed after ping")
                return False

    def _reconnect(self) -> bool:
        """Replace the connection, unless a transaction owns it.

        Returns:
            True when this call, or a concurrent one, produced a live connection.

        Raises:
            ConnectionLostError: if a transaction owns the connection; the
                caller must roll it back or abort it first.
        """
        stale = self._connection
        with self._connection_lock:
            # Another thread may have replaced the connection while this one
            # waited for the lock; reconnecting again would kill a healthy one.
            if self._connection is not None and self._connection is not stale:
                return True
            ensure_reconnect_allowed(self, "reconnect")
            try:
                self.log(logging.INFO, "Attempting to reconnect...")
                self.disconnect()
                self.connect()
                self.log(logging.INFO, "Reconnection successful")
                return True
            except Exception as e:
                self.log(logging.WARNING, f"Reconnection failed: {str(e)}")
                return False


    @classmethod
    def _split_sql_script(cls, sql: str) -> List[str]:
        """Split a multi-statement Oracle SQL script into executable units.

        Oracle thin driver ``cursor.execute()`` accepts only one statement at
        a time.  Naive ``split(';')`` mangles anonymous PL/SQL blocks such as
        ``BEGIN EXECUTE IMMEDIATE '...'; EXCEPTION WHEN OTHERS THEN NULL; END;``
        because the inner ``;`` after ``EXECUTE IMMEDIATE`` and inside the
        ``EXCEPTION`` block are not statement terminators.

        The script is scanned once, into lexical tokens, so quoted text and
        comments cannot contribute a terminator:

          * Single-quoted string literals (``'...''...'``) where ``;`` is data
          * Double-quoted identifiers (``"NAME"``) where ``;`` is data
          * Line comments (``-- ...``) and block comments (``/* ... */``)
          * Nested PL/SQL block keywords (BEGIN / DECLARE / END / IF / LOOP /
            CASE / FOR / WHILE) counted only when they are a whole word

        Top-level ``;`` outside a block terminates a statement.  Inside a
        block, ``;`` is part of the block body.  The trailing ``;`` is stripped
        from plain SQL DDL/DML (which oracledb rejects with ORA-00922 if
        present) but is preserved for PL/SQL blocks (which require ``END;``).
        """
        statements: List[str] = []
        depth = 0
        last_stmt_start = 0
        for token in iter_plsql_tokens(sql):
            if token.kind == PLSQL_WORD:
                keyword = token.text.upper()
                if keyword in PLSQL_BLOCK_OPENERS:
                    depth += 1
                elif keyword in PLSQL_BLOCK_CLOSERS and depth > 0:
                    depth -= 1
            elif token.kind == PLSQL_PUNCT and token.text == ";" and depth == 0:
                stmt = sql[last_stmt_start : token.end].strip()
                if stmt:
                    # Strip trailing semicolon for plain SQL DDL/DML;
                    # preserve it for PL/SQL blocks (BEGIN ... END;).
                    head = stmt.lstrip().upper()
                    if head.startswith("BEGIN ") or head.startswith("DECLARE "):
                        statements.append(stmt)
                    else:
                        statements.append(stmt[:-1].rstrip())
                last_stmt_start = token.end
        rest = sql[last_stmt_start:].strip()
        if rest:
            statements.append(rest)
        return statements

    def executescript(self, sql_script: str) -> None:
        """Execute a multi-statement SQL script.

        Oracle thin driver ``cursor.execute()`` accepts only a single statement
        per call.  This method splits the script with a state-machine-aware
        splitter (see ``_split_sql_script``) that respects string literals,
        comments and nested PL/SQL blocks (``BEGIN ... END;``), then runs each
        atomic statement individually.

        Each statement is wrapped so DDL errors (e.g. ``DROP TABLE`` of a
        non-existent table) do not abort the whole script: the caller's schema
        script already wraps DDL in anonymous PL/SQL exception handlers for
        that reason.  Plain PL/SQL blocks are executed as-is; plain SQL
        statements have their trailing ``;`` stripped to meet oracledb's
        single-statement requirement.
        """
        start_time = datetime.datetime.now()

        if not self._connection:
            self.connect()

        statements = self._split_sql_script(sql_script)

        cursor = None
        try:
            cursor = self._get_cursor()

            for stmt in statements:
                if stmt:
                    cursor.execute(stmt)

            duration = (datetime.datetime.now() - start_time).total_seconds()
            self.log(
                logging.INFO,
                f"SQL script executed, statements={len(statements)}, "
                f"duration_ms={duration * 1000:.2f}",
            )

        except OracleError as e:
            log_execution_error(self, e, None)
            self._handle_error(e)
        finally:
            self._close_cursor_quietly(cursor)

    def bulk_insert(self, options) -> 'QueryResult':
        """Insert multiple rows using Oracle-compatible single-row statements."""
        from rhosocial.activerecord.backend.base.operations import is_sql_expression

        if not options.rows:
            return QueryResult(affected_rows=0, data=[], duration=0.0, last_insert_id=None)

        if not self._connection:
            self.connect()

        table_name = self._qualified_name(options.table, options.schema_name)
        columns_sql = self._identifier_list(options.columns)
        placeholders = ", ".join([self.dialect.p()] * len(options.columns))
        sql = f"INSERT INTO {table_name} ({columns_sql}) VALUES ({placeholders})"
        if options.returning_columns:
            returning_sql = self._identifier_list(options.returning_columns)
            into_placeholders = ", ".join([self.dialect.p()] * len(options.returning_columns))
            sql = f"{sql} RETURNING {returning_sql} INTO {into_placeholders}"

        exec_options = ExecutionOptions(
            stmt_type=StatementType.DML,
            column_adapters=options.column_adapters,
            column_mapping=options.column_mapping,
            log_context=execution_log_context(options, "bulk_insert"),
        )
        log_batch_start(self, sql, options.rows, exec_options)

        cursor = None
        start_time = datetime.datetime.now()
        affected_rows = 0
        returned_data = []

        try:
            cursor = self._get_cursor()

            for row in options.rows:
                if any(is_sql_expression(value) for value in row):
                    raise QueryError("Oracle bulk_insert does not support SQL expressions in row values")

                converted_params = self._convert_datetime_params(tuple(row))
                oracle_sql, _ = self._convert_placeholders_to_oracle(sql, converted_params)
                exec_params = list(converted_params)
                out_vars = []

                if options.returning_columns:
                    for col in options.returning_columns:
                        col_lower = col.lower() if isinstance(col, str) else str(col).lower()
                        if col_lower == 'id':
                            out_var = cursor.var(int)
                        elif col_lower in ('created_at', 'updated_at'):
                            out_var = cursor.var(oracledb.DB_TYPE_TIMESTAMP_TZ)
                        elif col_lower in ('time_val',):
                            out_var = cursor.var(oracledb.DB_TYPE_VARCHAR)
                        else:
                            out_var = cursor.var(oracledb.DB_TYPE_VARCHAR)
                        out_vars.append(out_var)
                        exec_params.append(out_var)

                self._set_input_sizes_for_params(cursor, exec_params)
                cursor.execute(oracle_sql, exec_params)
                affected_rows += cursor.rowcount if cursor.rowcount > 0 else 1

                if options.returning_columns:
                    row_data = {}
                    for i, col in enumerate(options.returning_columns):
                        col_key = col if isinstance(col, str) else str(col)
                        value = out_vars[i].getvalue()
                        if isinstance(value, list) and len(value) == 1:
                            value = value[0]
                        if options.column_adapters and col_key in options.column_adapters:
                            adapter, target_type = options.column_adapters[col_key]
                            value = adapter.from_database(value, target_type)
                        field_key = options.column_mapping.get(col_key, col_key) if options.column_mapping else col_key
                        row_data[field_key] = value
                    returned_data.append(row_data)

            duration = (datetime.datetime.now() - start_time).total_seconds()
            log_batch_summary(
                self, sql, options.rows, affected_rows, duration, exec_options
            )

            if options.auto_commit:
                self._handle_auto_commit_if_needed()

            return QueryResult(
                affected_rows=affected_rows,
                data=returned_data if options.returning_columns else None,
                duration=duration,
                last_insert_id=None,
            )

        except Exception as e:
            log_execution_error(self, e, exec_options)
            if isinstance(e, DatabaseError):
                raise
            if isinstance(e, OracleError):
                self._handle_error(e)
            raise
        finally:
            self._close_cursor_quietly(cursor)

    def insert(self, options) -> 'QueryResult':
        """
        Insert a record with special handling for Oracle RETURNING INTO clause.

        Oracle requires RETURNING ... INTO syntax with output bind variables.
        This method uses the Expression-Dialect pattern to generate proper Oracle SQL.
        """
        from rhosocial.activerecord.backend.base.operations import is_sql_expression
        from rhosocial.activerecord.backend.expression import InsertStatement, Parameter
        from rhosocial.activerecord.backend.expression.objects import Table
        from rhosocial.activerecord.backend.expression.statements import ValuesSource, ReturningClause
        from rhosocial.activerecord.backend.expression import Column as ExprColumn
        from rhosocial.activerecord.backend.options import ExecutionOptions, StatementType

        # Process values - wrap in Parameter if not already an expression.
        # Datetimes bound to a text-carrier column are serialized first so a
        # native TIMESTAMP bind never reaches a CLOB (ORA-00932).
        data = self._coerce_datetime_for_text_columns(options)
        processed_values = []
        for v in data.values():
            if is_sql_expression(v):
                processed_values.append(v)
            else:
                processed_values.append(Parameter(self.dialect, v))

        # Create ValuesSource
        values_source = ValuesSource(self.dialect, [processed_values])

        data_keys = {str(key).lower(): key for key in options.data.keys()}
        returning_keys = [str(col).lower() for col in options.returning_columns or []]
        returning_values_provided = bool(returning_keys) and all(col in data_keys for col in returning_keys)

        # Create ReturningClause if specified
        returning_clause = None
        if options.returning_columns and not returning_values_provided:
            returning_expressions = [ExprColumn(self.dialect, col) for col in options.returning_columns]
            returning_clause = ReturningClause(self.dialect, returning_expressions)

        # Create InsertStatement and generate SQL. The target is the table
        # object, so its owner -- when there is one -- is quoted by the same
        # rules as every other Oracle name rather than being spliced in here.
        insert_expr = InsertStatement(
            dialect=self.dialect,
            into=Table(
                self.dialect, options.table, schema_name=options.schema_name
            ),
            source=values_source,
            columns=list(options.data.keys()),
            returning=returning_clause,
        )

        sql, params = insert_expr.to_sql()

        exec_options = ExecutionOptions(
            stmt_type=StatementType.DML,
            column_adapters=options.column_adapters,
            column_mapping=options.column_mapping,
            log_context=execution_log_context(options, "insert"),
        )

        # Handle RETURNING INTO clause
        if options.returning_columns and returning_values_provided:
            result = self.execute(sql, params, options=exec_options)
            row_data = {}
            for col in options.returning_columns:
                col_key = col if isinstance(col, str) else str(col)
                data_key = data_keys[col_key.lower()]
                field_key = (
                    options.column_mapping.get(col_key, options.column_mapping.get(col_key.lower(), col_key))
                    if options.column_mapping else col_key
                )
                row_data[field_key] = options.data[data_key]
            result.data = [row_data]
        elif options.returning_columns:
            self._current_returning_table = (
                f"{options.schema_name}.{options.table}" if options.schema_name else options.table
            )
            try:
                result = self._execute_with_returning_into(
                    sql, params, options.returning_columns,
                    options.column_adapters, options.column_mapping,
                    is_insert=True,
                    options=exec_options,
                )
            finally:
                self._current_returning_table = None
        else:
            result = self.execute(sql, params, options=exec_options)

        if options.auto_commit:
            self._handle_auto_commit_if_needed()

        return result

    def update(self, options) -> 'QueryResult':
        """
        Update records with special handling for Oracle RETURNING INTO clause.

        Oracle requires RETURNING ... INTO syntax with output bind variables.
        This method uses the Expression-Dialect pattern to generate proper Oracle SQL.
        """
        from rhosocial.activerecord.backend.base.operations import is_sql_expression
        from rhosocial.activerecord.backend.expression import UpdateStatement, Parameter
        from rhosocial.activerecord.backend.expression.objects import Table
        from rhosocial.activerecord.backend.expression.statements import ReturningClause
        from rhosocial.activerecord.backend.expression import Column as ExprColumn
        from rhosocial.activerecord.backend.options import ExecutionOptions, StatementType

        # Process assignments. Datetimes bound to a text-carrier column are
        # serialized first so a native TIMESTAMP bind never reaches a CLOB.
        data = self._coerce_datetime_for_text_columns(options)
        assignments = {}
        for k, v in data.items():
            if is_sql_expression(v):
                assignments[k] = v
            else:
                assignments[k] = Parameter(self.dialect, v)

        # Create ReturningClause if specified
        returning_clause = None
        if options.returning_columns:
            returning_expressions = [ExprColumn(self.dialect, col) for col in options.returning_columns]
            returning_clause = ReturningClause(self.dialect, returning_expressions)

        # Create UpdateStatement and generate SQL. The target is the table
        # object, so its owner -- when there is one -- is quoted by the same
        # rules as every other Oracle name rather than being spliced in here.
        update_expr = UpdateStatement(
            dialect=self.dialect,
            table=Table(
                self.dialect, options.table, schema_name=options.schema_name
            ),
            assignments=assignments,
            where=options.where,
            returning=returning_clause,
        )

        sql, params = update_expr.to_sql()

        exec_options = ExecutionOptions(
            stmt_type=StatementType.DML,
            column_adapters=options.column_adapters,
            column_mapping=options.column_mapping,
            log_context=execution_log_context(options, "update"),
        )

        # Handle RETURNING INTO clause
        if options.returning_columns:
            self._current_returning_table = (
                f"{options.schema_name}.{options.table}" if options.schema_name else options.table
            )
            try:
                return self._execute_with_returning_into(
                    sql, params, options.returning_columns,
                    options.column_adapters, options.column_mapping,
                    is_insert=False,
                    options=exec_options,
                )
            finally:
                self._current_returning_table = None

        # Standard execution without RETURNING
        result = self.execute(sql, params, options=exec_options)

        if options.auto_commit:
            self._handle_auto_commit_if_needed()

        return result

    def delete(self, options) -> 'QueryResult':
        """
        Delete records with special handling for Oracle RETURNING INTO clause.

        Oracle requires RETURNING ... INTO syntax with output bind variables.
        This method uses the Expression-Dialect pattern to generate proper Oracle SQL.
        """
        from rhosocial.activerecord.backend.expression import DeleteStatement
        from rhosocial.activerecord.backend.expression.objects import Table
        from rhosocial.activerecord.backend.expression.statements import ReturningClause
        from rhosocial.activerecord.backend.expression import Column as ExprColumn
        from rhosocial.activerecord.backend.options import ExecutionOptions, StatementType

        # Create ReturningClause if specified
        returning_clause = None
        if options.returning_columns:
            returning_expressions = [ExprColumn(self.dialect, col) for col in options.returning_columns]
            returning_clause = ReturningClause(self.dialect, returning_expressions)

        # Create DeleteStatement and generate SQL. The target is the table
        # object, so its owner -- when there is one -- is quoted by the same
        # rules as every other Oracle name rather than being spliced in here.
        delete_expr = DeleteStatement(
            dialect=self.dialect,
            tables=Table(
                self.dialect, options.table, schema_name=options.schema_name
            ),
            where=options.where,
            returning=returning_clause,
        )

        sql, params = delete_expr.to_sql()

        exec_options = ExecutionOptions(
            stmt_type=StatementType.DML,
            column_adapters=options.column_adapters,
            column_mapping=options.column_mapping,
            log_context=execution_log_context(options, "delete"),
        )

        # Handle RETURNING INTO clause
        if options.returning_columns:
            self._current_returning_table = (
                f"{options.schema_name}.{options.table}" if options.schema_name else options.table
            )
            try:
                return self._execute_with_returning_into(
                    sql, params, options.returning_columns,
                    options.column_adapters, options.column_mapping,
                    is_insert=False,
                    options=exec_options,
                )
            finally:
                self._current_returning_table = None

        # Standard execution without RETURNING
        result = self.execute(sql, params, options=exec_options)

        if options.auto_commit:
            self._handle_auto_commit_if_needed()

        return result

    def _execute_with_returning_into(self, sql: str, params: tuple, returning_columns: list,
                                       column_adapters=None, column_mapping=None,
                                       is_insert: bool = False,
                                       options: Optional[ExecutionOptions] = None,
                                       ) -> 'QueryResult':
        """
        Execute INSERT/UPDATE/DELETE with RETURNING INTO clause using Oracle's output variables.

        Oracle requires: RETURNING col1, col2 INTO :out1, :out2
        This method:
        1. Adds the INTO clause with placeholders
        2. Converts all ? placeholders to Oracle :N format
        3. Creates output variables with cursor.var()
        4. Executes and retrieves returned values

        Args:
            is_insert: ``True`` when the executed statement is an INSERT. For
                INSERTs, the Oracle thin client sometimes reports
                ``cursor.rowcount == 0`` even though exactly one row was
                inserted, so the affected-count is promoted to 1 in that
                case. For UPDATE/DELETE, a rowcount of 0 must be preserved
                verbatim — otherwise optimistic-locking (which inspects
                ``affected_rows == 0`` to detect concurrent modification)
                goes undetected.
        """
        from rhosocial.activerecord.backend.result import QueryResult

        params = unwrap_sensitive(params)
        log_execution_start(self, sql, params, options)

        if not self._connection:
            self.connect()

        cursor = None
        start_time = datetime.datetime.now()

        try:
            cursor = self._get_cursor()

            # Count the number of returning columns
            num_returning = len(returning_columns)

            # Add INTO clause if not already present (check for "RETURNING ... INTO" pattern)
            # Note: We check for "INTO" after "RETURNING" to distinguish from "INSERT INTO"
            if ' RETURNING ' in sql.upper() and ' RETURNING ' in sql.upper() and sql.upper().find(' RETURNING ') > 0:
                # Check if INTO clause already exists after RETURNING
                returning_pos = sql.upper().find(' RETURNING ')
                after_returning = sql[returning_pos:].upper()
                if ' INTO ' not in after_returning:
                    # Add INTO clause with placeholders
                    into_placeholders = ', '.join([self.dialect.p()] * num_returning)
                    sql = f"{sql} INTO {into_placeholders}"

            # Convert input params for datetime preservation
            converted_params = self._convert_datetime_params(params) if params else None

            # Convert ? placeholders to Oracle :N format
            oracle_sql, _ = self._convert_placeholders_to_oracle(sql, converted_params)

            # Create output variables for each returning column
            out_vars = []
            exec_params = list(converted_params) if converted_params else []

            # Create cursor variables for output
            for col in returning_columns:
                col_key = col if isinstance(col, str) else str(col)
                col_lower = col_key.lower()
                # Determine appropriate output variable type.  The deciding factor
                # is the actual Oracle DATA_TYPE for the column (introspected via
                # ``_lookup_oracle_data_type``), not the model-side python type:
                # the same model can be bound to different Oracle column types
                # depending on the schema file.
                if col_lower in ('created_at', 'updated_at'):
                    # Use DB_TYPE_TIMESTAMP_TZ to preserve microseconds and timezone
                    out_var = cursor.var(oracledb.DB_TYPE_TIMESTAMP_TZ)
                elif col_lower in ('time_val',):
                    out_var = cursor.var(oracledb.DB_TYPE_VARCHAR)
                else:
                    out_var = self._make_out_var_for_column(cursor, col_key)
                out_vars.append(out_var)
                exec_params.append(out_var)

            # Execute the SQL with input params and output variables
            self._set_input_sizes_for_params(cursor, exec_params)
            cursor.execute(oracle_sql, exec_params)

            duration = (datetime.datetime.now() - start_time).total_seconds()

            # Extract returned values from output variables
            data = []
            row_data = {}
            for i, col in enumerate(returning_columns):
                col_key = col if isinstance(col, str) else str(col)
                value = out_vars[i].getvalue()
                # A multi-row statement does not fail: every output bind comes
                # back as one list inside a single row, and a zero-row statement
                # leaves an empty list, never the bind's initial value. A single
                # row is a one-element list.
                if isinstance(value, list) and len(value) == 1:
                    value = value[0]
                # Apply column adapter if available to convert types (e.g. str -> time)
                if column_adapters and col_key in column_adapters:
                    adapter, target_type = column_adapters[col_key]
                    value = adapter.from_database(value, target_type)
                row_data[col_key] = value
            # No affected row means no row to hand back. The guard uses the
            # affected count, not the bind's contents: a zero-row statement's
            # bind is ``[]`` and a multi-row statement's bind is a list in one
            # row, so neither value alone says how many rows the statement
            # touched.
            data = [row_data] if (cursor.rowcount > 0 or is_insert) else []

            summary_data = data if (cursor.rowcount > 0 or is_insert) else None
            stmt_type = options.stmt_type if options is not None else StatementType.DML
            log_execution_summary(
                self, stmt_type, sql, cursor, summary_data, duration, options
            )

            result = QueryResult(
                affected_rows=cursor.rowcount if cursor.rowcount > 0 or not is_insert else 1,
                data=data,
                duration=duration,
                last_insert_id=None
            )

            # Auto-commit DML when not in an enclosing transaction.  Without
            # this, Oracle (which has autocommit disabled by default in the
            # thin driver) would silently hold the row change in the session
            # transaction until the connection is closed -- and even then the
            # DML would be rolled back rather than committed.
            self._handle_auto_commit_if_needed()
            return result

        except Exception as e:
            log_execution_error(self, e, options)
            if isinstance(e, DatabaseError):
                raise
            if isinstance(e, OracleError):
                self._handle_error(e)
            raise
        finally:
            self._close_cursor_quietly(cursor)

    def _make_out_var_for_column(self, cursor, column_name: str):
        """Create an Oracle ``cursor.var`` of the proper DB_TYPE for ``column_name``.

        Looks up the column in the currently-executing RETURNING INTO target
        table (set via ``_current_returning_table`` by ``insert``/``update``
        /``delete``/``bulk_insert``) and returns a ``cursor.var`` of the
        matching ``oracledb.DB_TYPE_*``.  Falls back to VARCHAR for unknown
        columns.
        """
        table_name = self._current_returning_table
        data_type = self._lookup_oracle_data_type(table_name, column_name) if table_name else None
        if data_type:
            if "NUMBER" in data_type and "VARCHAR" not in data_type:
                return cursor.var(int)
            if "DATE" in data_type or "TIMESTAMP" in data_type:
                return cursor.var(oracledb.DB_TYPE_TIMESTAMP_TZ)
            if "CLOB" in data_type:
                return cursor.var(oracledb.DB_TYPE_CLOB)
            if "BLOB" in data_type:
                return cursor.var(oracledb.DB_TYPE_BLOB)
            if "RAW" in data_type:
                return cursor.var(oracledb.DB_TYPE_RAW)
        return cursor.var(oracledb.DB_TYPE_VARCHAR)

    def _lookup_oracle_data_type(self, table_name: str, column_name: str) -> Optional[str]:
        """Return the Oracle DATA_TYPE for ``column_name`` in ``table_name``.

        Uses a per-backend in-memory cache.  Returns ``None`` if the column
        cannot be introspected (for instance the table has not been created
        yet).  Called from :meth:`_make_out_var_for_column` to pick the
        proper ``oracledb.DB_TYPE_*`` for RETURNING INTO bind variables.
        """
        cache = self._oracle_data_type_cache
        key = self._returning_lookup_key(table_name, column_name)
        if key in cache:
            return cache[key]
        if not self._connection:
            try:
                self.connect()
            except Exception:
                return None
        try:
            cur = self._connection.cursor()
            try:
                self.dialect.get_parameter_placeholder()
                if key[0]:
                    cur.execute(
                        "SELECT DATA_TYPE FROM ALL_TAB_COLUMNS "
                        "WHERE OWNER = :1 AND TABLE_NAME = :2 AND COLUMN_NAME = :3",
                        [key[0], key[1], key[2]],
                    )
                else:
                    cur.execute(
                        "SELECT DATA_TYPE FROM USER_TAB_COLUMNS "
                        "WHERE TABLE_NAME = :1 AND COLUMN_NAME = :2",
                        [key[1], key[2]],
                    )
                row = cur.fetchone()
                data_type = row[0].upper() if row and row[0] else None
                cache[key] = data_type
                return data_type
            finally:
                cur.close()
        except Exception as e:
            self.log(logging.WARNING, f"Failed to introspect column {key[0]}.{key[1]}.{key[2]}: {e}")
            cache[key] = None
            return None

    @staticmethod
    def _returning_lookup_key(table_name: str, column_name: str) -> Tuple[str, str, str]:
        """Split an optional ``SCHEMA.TABLE`` qualifier into a lookup key."""
        raw_table = str(table_name)
        owner = ""
        if "." in raw_table:
            owner, _, raw_table = raw_table.partition(".")
        return owner.upper(), raw_table.upper(), str(column_name).upper()
