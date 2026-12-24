# src/rhosocial/activerecord/backend/impl/oracle/backend/async_backend.py
"""
Oracle asynchronous backend implementation.

This module provides the async implementation for interacting with Oracle databases
using oracledb's async support (thin mode).
"""
import asyncio
import datetime
import logging
from typing import List, Optional, Tuple

import oracledb
from oracledb.exceptions import Error as OracleError

from rhosocial.activerecord.backend.base import (
    AsyncStorageBackend,
    ensure_reconnect_allowed,
)
from rhosocial.activerecord.backend.errors import (
    ConnectionError,
    DatabaseError,
    QueryError,
    TransactionError,
)
from rhosocial.activerecord.backend.explain import AsyncExplainBackendMixin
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
from ..async_transaction import AsyncOracleTransactionManager
from ..mixins import OracleBackendMixin
from ..protocols.driver_values import Readable
from ..version import (
    VERSION_FULL_QUERY,
    VERSION_QUERY,
    normalize_version,
    parse_version_row,
    product_name_from_row,
    ru_from_version_full,
    select_version_row,
)
from .backend import OracleBackend


class AsyncOracleBackend(
    OracleBackendMixin,
    IntrospectorBackendMixin,
    AsyncExplainBackendMixin,
    AsyncStorageBackend,
):
    """Oracle asynchronous backend implementation using oracledb thin mode."""

    # The async backend owns the same library logger as its sync twin so one
    # backend type has one logger name.
    _logger_name = "rhosocial.activerecord.backend.oracle"

    def __init__(self, **kwargs):
        """Initialize async Oracle backend.

        ``version`` defaults to ``None`` — "not stated and not yet measured" —
        for the same reason as on the sync backend: a silent ``(19, 0, 0)`` is a
        claim no measurement supports, and it is indistinguishable from one that
        is. See ``version.py`` and :meth:`get_server_version`.
        """
        version = kwargs.pop('version', None)
        version_full = kwargs.pop('version_full', None)
        ru_version = kwargs.pop('ru_version', None)

        connection_config = kwargs.get('connection_config')

        if connection_config is None:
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

            if 'port' not in config_params:
                config_params['port'] = 1521
            if 'host' not in config_params:
                config_params['host'] = 'localhost'

            kwargs['connection_config'] = OracleConnectionConfig(**config_params)

        super().__init__(**kwargs)

        self._version = version
        self._version_full = normalize_version(version_full, minimum_length=2) or None
        self._ru_version = (
            ru_version if ru_version is not None else ru_from_version_full(self._version_full)
        )
        self._current_column_types = None
        self._current_returning_table: Optional[str] = None
        self._oracle_data_type_cache: dict = {}
        self._dialect = None
        self._transaction_manager = AsyncOracleTransactionManager(self, self.logger)
        # Serialises connect/disconnect/reconnect/ping across tasks. Created
        # lazily: on Python 3.9 an asyncio.Lock() binds to the thread's current
        # event loop, and a backend may be constructed before one exists.
        self._connection_lock: Optional[asyncio.Lock] = None

        self._register_oracle_adapters()
        self.log(logging.INFO, f"AsyncOracleBackend initialized for version {self._version}")

    def _lock(self) -> asyncio.Lock:
        """The connection lock, created inside the running loop."""
        if self._connection_lock is None:
            self._connection_lock = asyncio.Lock()
        return self._connection_lock

    def _create_introspector(self):
        """Create an Oracle async introspector."""
        from ..introspection import AsyncOracleIntrospector
        from ..introspection.executor import AsyncOracleIntrospectorExecutor
        return AsyncOracleIntrospector(self, AsyncOracleIntrospectorExecutor(self))

    @property
    def transaction_manager(self) -> AsyncOracleTransactionManager:
        """Get the transaction manager, creating it on demand.

        ``disconnect()`` discards the manager together with the connection it
        belonged to, so a backend that reconnects starts a clean transaction
        instead of inheriting a dead session's state. The manager reads the
        backend's current connection at use time, so it never holds a stale one.
        """
        if self._transaction_manager is None:
            self._transaction_manager = AsyncOracleTransactionManager(self, self.logger)
        return self._transaction_manager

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

    async def introspect_and_adapt(self) -> None:
        """Introspect backend and adapt to actual server capabilities."""
        if not self._connection:
            await self.connect()
        previous_version = self._version
        previous_version_full = self._version_full
        previous_ru_version = self._ru_version
        previous_dialect = self._dialect
        actual_version = await self.get_server_version()
        actual_version_full = self._version_full
        if actual_version_full is None:
            actual_version_full = await self.get_server_version_full()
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

    async def connect(self):
        """Establish async connection to Oracle database.

        Idempotent: if the backend already holds an open connection, the
        existing connection is closed before opening a new one. This avoids
        orphaning server-side sessions (which contributed to ORA-12516 /
        DPY-6005 dispatcher exhaustion during long test runs) when
        ``connect()`` is invoked more than once on the same backend.

        Raises:
            ConnectionLostError: if a transaction owns the current connection.
                Replacing it would split the caller's work across two sessions.
        """
        async with self._lock():
            await self._connect_locked()

    async def _connect_locked(self):
        """Open the connection; the caller holds ``_connection_lock``."""
        ensure_reconnect_allowed(self, "connect")
        try:
            if self._connection is not None:
                try:
                    self.log(
                        logging.DEBUG,
                        "connect() called on an already-open async backend; "
                        "closing previous connection first.",
                    )
                    await self._disconnect_locked()
                except Exception as e:
                    self.log(logging.WARNING, f"Error closing previous connection: {e}")

            config = self.config
            dsn = config.get_dsn() if isinstance(config, OracleConnectionConfig) else None
            if not dsn:
                dsn = f"{config.host}:{config.port}/{config.database}"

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

            # Use async connection
            self._connection = await oracledb.connect_async(**conn_params)

            # Set NLS date format to match ISO format for datetime string binding
            cursor = self._connection.cursor()
            await cursor.execute("ALTER SESSION SET NLS_DATE_FORMAT = 'YYYY-MM-DD HH24:MI:SS'")
            await cursor.execute("ALTER SESSION SET NLS_TIMESTAMP_FORMAT = 'YYYY-MM-DD HH24:MI:SS.FF'")
            await cursor.execute("ALTER SESSION SET NLS_TIMESTAMP_TZ_FORMAT = 'YYYY-MM-DD HH24:MI:SS.FF TZH:TZM'")
            cursor.close()

            # The manager is discarded together with the connection it
            # belonged to; only create one when there is none. It reads
            # ``backend._connection`` at use time, so it is never stale.
            if self._transaction_manager is None:
                self._transaction_manager = AsyncOracleTransactionManager(self, self.logger)

            self.log(logging.INFO, f"Connected to Oracle database (async): {dsn}")
        except OracleError as e:
            self.log(
                logging.DEBUG,
                f"Failed to connect to Oracle database (will re-raise): {str(e)}",
            )
            raise ConnectionError(f"Failed to connect to Oracle: {str(e)}") from e

    async def disconnect(self):
        """Close async connection to Oracle database.

        An active transaction is rolled back first.  Whatever happens to that
        rollback (it typically fails when the session already died), the
        connection object and the transaction manager are cleared in
        ``finally``: keeping a dead connection installed would let the next
        statement silently run outside the caller's transaction.
        """
        async with self._lock():
            await self._disconnect_locked()

    async def _disconnect_locked(self):
        """Close the connection; the caller holds ``_connection_lock``."""
        connection = self._connection
        manager = self._transaction_manager
        if connection is None:
            self._connection = None
            self._cursor = None
            self._transaction_manager = None
            self.log(logging.DEBUG, "Disconnect called on already closed connection")
            return

        self.log(logging.INFO, "Disconnecting from Oracle database (async)")
        try:
            # Rollback any active transaction while the connection is still
            # installed: the manager reads it from the backend.
            if manager is not None and manager.is_active:
                self.log(logging.WARNING, "Active transaction detected during disconnect, rolling back")
                try:
                    await manager.rollback()
                except Exception as exc:  # noqa: BLE001 - the close must still run
                    self.log(
                        logging.WARNING,
                        f"Rollback during disconnect failed; the transaction outcome is "
                        f"unknown and the manager is discarded: {exc}",
                    )

            await connection.close()
            self.log(logging.INFO, "Disconnected from Oracle database (async)")
        except OracleError as e:
            self.log(logging.WARNING, f"Error during disconnection (ignored): {str(e)}")
        finally:
            self._connection = None
            self._cursor = None
            self._transaction_manager = None


    async def _close_cursor_quietly(self, cursor) -> None:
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

    async def _handle_auto_commit(self) -> None:
        """Issue an explicit COMMIT on the connection when not in a transaction.

        Mirror of the sync ``_handle_auto_commit``.  Without this, the
        worker pool tests would silently roll back any DML they perform
        when the worker's connection is closed at shutdown.

        A failed commit is *not* swallowed: raising :class:`TransactionError`
        with the driver error as its cause is what stops a caller from
        believing a write succeeded when it was never persisted.
        """
        if self._connection is None:
            return
        try:
            await self._connection.commit()
        except Exception as exc:
            raise TransactionError(f"Auto-commit failed: {exc}") from exc

    async def _get_cursor(self):
        """Get an async database cursor."""
        if not self._connection:
            await self.connect()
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

    async def _coerce_datetime_for_text_columns(self, options) -> dict:
        """Serialize ``datetime`` values whose target column is a text carrier.

        Async mirror of :meth:`OracleBackend._coerce_datetime_for_text_columns`:
        a datetime field declared as ``TextType()`` lands in a CLOB, which
        cannot accept a native TIMESTAMP bind (ORA-00932). Native timestamp
        columns are left alone.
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
            declared = await self._lookup_oracle_data_type_async(table, str(key)) or ""
            if any(carrier in declared for carrier in ("CLOB", "VARCHAR", "NVARCHAR", "LONG")):
                coerced[key] = data[key].isoformat()
        return coerced

    async def _process_result_set(
        self, cursor, is_select, column_adapters=None, column_mapping=None
    ):
        if not is_select:
            return None
        rows = await cursor.fetchall()
        if not rows:
            return []
        column_names = [desc[0].strip('"') for desc in cursor.description]
        final_results = []
        adapters = column_adapters or {}
        mapping = column_mapping or {}
        col_types = self._current_column_types
        for row in rows:
            row_dict = dict(zip(column_names, row))
            for col_name, value in list(row_dict.items()):
                if isinstance(value, Readable):
                    value = await value.read()
                row_dict[col_name] = value
            # Oracle CHAR/NCHAR pads values with spaces. Strip trailing spaces.
            if col_types is not None:
                for col_name, value in list(row_dict.items()):
                    if value is not None and isinstance(value, str):
                        db_type = col_types.get(col_name)
                        if db_type in (oracledb.DB_TYPE_CHAR, oracledb.DB_TYPE_NCHAR):
                            row_dict[col_name] = value.rstrip()
            adapted_row = self.adapt_row_types(row_dict, adapters)
            final_row = self.remap_row_columns(adapted_row, mapping)
            final_results.append(final_row)
        return final_results

    def _set_input_sizes_for_params(self, cursor, params) -> None:
        """Declare the bind type a value needs, where the default would lose it.

        Same contract as the synchronous method: a long string is bound as
        CLOB, a naive ``datetime`` as ``TIMESTAMP`` (the default is ``DATE``,
        which drops microseconds), and an aware one as
        ``TIMESTAMP WITH TIME ZONE`` so its offset is carried.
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

    async def _execute_explain_plan(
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
        await self.execute(
            explain_sql,
            params,
            options=ExecutionOptions(
                stmt_type=StatementType.EXPLAIN, process_result_set=False
            ),
        )
        return await self.execute(
            PLAN_TABLE_QUERY,
            (statement_id,),
            options=ExecutionOptions(
                stmt_type=StatementType.DQL, process_result_set=True
            ),
        )

    async def execute(
        self, sql: str, params: Optional[Tuple] = None, *,
        options: Optional[ExecutionOptions] = None, **kwargs
    ) -> QueryResult:
        """Execute a SQL statement asynchronously.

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
        from rhosocial.activerecord.backend.options import StatementType
        from ..mixins.explain import explain_plan_parts

        plan_parts = explain_plan_parts(sql)
        if plan_parts is not None:
            return await self._execute_explain_plan(plan_parts, params)

        if options is None:
            from rhosocial.activerecord.backend.options import ExecutionOptions
            options = ExecutionOptions(stmt_type=StatementType.DDL)

        params = unwrap_sensitive(params)
        log_execution_start(self, sql, params, options)

        cursor = None
        start_time = datetime.datetime.now()

        try:
            cursor = await self._get_cursor()

            # Convert ? placeholders to Oracle :N format at the final step
            oracle_sql, oracle_params = self._convert_placeholders_to_oracle(sql, params)

            if oracle_params:
                self._set_input_sizes_for_params(cursor, oracle_params)
                await cursor.execute(oracle_sql, oracle_params)
            else:
                await cursor.execute(oracle_sql)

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

            # See the sync backend: a query-classified statement with no result
            # set must not be fetched, or DPY-1003 aborts the commit that follows.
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

            # Store column type info for _process_result_set to handle CHAR padding
            self._current_column_types = {
                desc[0].strip('"'): desc[1] for desc in cursor.description
            } if is_select and cursor.description else None

            # Process result set using parent's method for type adaptation
            try:
                data = await self._process_result_set(cursor, is_select, column_adapters, column_mapping)
            finally:
                self._current_column_types = None

            log_execution_summary(
                self, options.stmt_type, sql, cursor, data, duration, options
            )

            result = QueryResult(
                affected_rows=cursor.rowcount,
                data=data,
                duration=duration,
                last_insert_id=None
            )

            # Apply auto-commit semantics consistent with the core async
            # ExecutionMixin contract (see base/execution.py:262).
            # Without this, async INSERT/UPDATE/DELETE issued outside
            # explicit transactions against `pool.connection()` contexts
            # would never be persisted, leading to data visibility bugs
            # (see testsuite basic/connection/test_active_record_crud.py).
            await self._handle_auto_commit_if_needed()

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
            await self._close_cursor_quietly(cursor)

    async def execute_many(
        self,
        sql: str,
        params_list: List[Tuple],
        *,
        options: Optional[ExecutionOptions] = None,
    ) -> QueryResult:
        """Execute the same SQL statement multiple times asynchronously."""
        if options is None:
            options = ExecutionOptions(stmt_type=StatementType.DML)

        params_list = [unwrap_sensitive(params) for params in params_list]
        log_batch_start(self, sql, params_list, options)

        if not self._connection:
            await self.connect()

        cursor = None
        start_time = datetime.datetime.now()

        try:
            cursor = await self._get_cursor()

            # Convert ? placeholders to Oracle :N format (same as execute)
            oracle_sql, _ = self._convert_placeholders_to_oracle(sql, ())

            affected_rows = 0
            for params in params_list:
                await cursor.execute(oracle_sql, params)
                affected_rows += cursor.rowcount

            duration = (datetime.datetime.now() - start_time).total_seconds()

            log_batch_summary(
                self, sql, params_list, affected_rows, duration, options
            )

            # Same auto-commit contract as ``execute`` (see the sync twin).
            await self._handle_auto_commit_if_needed()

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
            await self._close_cursor_quietly(cursor)

    def get_cached_server_version(self) -> Optional[Tuple[int, int, int]]:
        """The version this backend already knows, without a round trip.

        The asynchronous twin of the sync method: ``_version`` is what the
        constructor was told or what :meth:`get_server_version` measured, and
        introspection's status surface reports it rather than opening a
        connection just to learn a number it already holds.
        """
        return self._version

    async def get_server_version(self) -> Optional[Tuple[int, int, int]]:
        """Read the server's own release version, asynchronously.

        The row is chosen by :func:`~..version.select_version_row` and **no
        product name is matched** — see the sync
        :meth:`~.backend.OracleBackend.get_server_version` and ``version.py`` for
        the measurements: ``PRODUCT`` is ``'Oracle AI Database 26ai Free'`` on the
        current 23.0 line, and matching it is what made every version gate in
        this backend fall through to its fallback.

        Returns ``None`` when the version cannot be read. The previous ``(19, 0,
        0)`` was an unmeasured claim that made every gate above 19 answer "too
        old"; ``None`` clears ``self._version``, leaving the dialect unadapted so
        the gates refuse rather than guess.
        """
        if not self._connection:
            await self.connect()

        cursor = None
        try:
            cursor = await self._get_cursor()
            product: Optional[str] = None
            try:
                await cursor.execute(VERSION_FULL_QUERY)
                rows = await cursor.fetchall()
                row = select_version_row(rows)
                base, version_full = parse_version_row(row)
                product = product_name_from_row(row)
            except Exception:
                cursor.close()
                cursor = await self._get_cursor()
                await cursor.execute(VERSION_QUERY)
                rows = await cursor.fetchall()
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
            await self._close_cursor_quietly(cursor)

    async def get_server_version_full(self) -> Optional[Tuple[int, ...]]:
        """Return the full Oracle version, including the RU when available.

        ``None`` means "not known"; see the sync backend's method of the same
        name for why the full string matters to the 23.0 line.
        """
        if self._version_full is not None:
            return self._version_full
        await self.get_server_version()
        return self._version_full

    async def ping(self, reconnect: bool = True) -> bool:
        """Ping the Oracle server asynchronously.

        The whole probe-and-reconnect runs under the connection lock, so two
        tasks can never reconnect over each other (the loser would close the
        winner's connection). A dead session is only replaced when no
        transaction owns it.

        Raises:
            ConnectionLostError: if a reconnect is needed while a transaction
                is active. Roll the transaction back or abort it first.
        """
        async with self._lock():
            return await self._ping_locked(reconnect)

    async def _ping_locked(self, reconnect: bool) -> bool:
        """Probe the connection; the caller holds ``_connection_lock``."""
        if not self._connection:
            self.log(logging.DEBUG, "No active connection during ping")
            if not reconnect:
                return False
            ensure_reconnect_allowed(self, "ping")
            try:
                self.log(logging.INFO, "Reconnecting during ping")
                await self._connect_locked()
                return True
            except ConnectionError as e:
                self.log(logging.WARNING, f"Reconnection failed during ping: {str(e)}")
                return False

        connection = self._connection
        try:
            self.log(logging.DEBUG, "Testing the connection with a liveness probe")
            cursor = connection.cursor()
            try:
                await cursor.execute("SELECT 1 FROM DUAL")
                await cursor.fetchone()
            finally:
                cursor.close()
            return True
        except Exception as e:
            self.log(logging.WARNING, f"Oracle connection ping failed: {str(e)}")
            if not reconnect:
                return False
            # Raises ConnectionLostError instead of returning False when a
            # transaction owns the connection.
            if await self._reconnect_locked(connection):
                return True
            self.log(logging.WARNING, "Reconnection failed after ping")
            return False

    async def _reconnect(self) -> bool:
        """Replace the connection, unless a transaction owns it.

        Returns:
            True when this call, or a concurrent one, produced a live connection.

        Raises:
            ConnectionLostError: if a transaction owns the connection.
        """
        stale = self._connection
        async with self._lock():
            return await self._reconnect_locked(stale)

    async def _reconnect_locked(self, stale=None) -> bool:
        """Reconnect; the caller holds ``_connection_lock``."""
        if self._connection is not None and self._connection is not stale:
            # Another task replaced the connection while this one waited for
            # the lock; reconnecting again would kill a healthy one.
            return True
        ensure_reconnect_allowed(self, "reconnect")
        try:
            self.log(logging.INFO, "Attempting to reconnect...")
            await self._disconnect_locked()
            await self._connect_locked()
            self.log(logging.INFO, "Reconnection successful")
            return True
        except Exception as exc:
            self.log(logging.WARNING, f"Reconnection failed: {str(exc)}")
            return False


    async def executescript(self, sql_script: str) -> None:
        """Execute a multi-statement SQL script asynchronously.

        Oracle thin driver ``cursor.execute()`` accepts only a single statement
        per call.  This method delegates to the synchronous splitter
        ``_split_sql_script`` (which respects string literals, comments and
        nested PL/SQL blocks) so PL/SQL statements such as
        ``BEGIN ... EXCEPTION ... END;`` are not mis-split into invalid
        fragments the way a naive ``split(';')`` would.
        """
        start_time = datetime.datetime.now()

        if not self._connection:
            await self.connect()

        statements = OracleBackend._split_sql_script(sql_script)

        cursor = None
        try:
            cursor = await self._get_cursor()

            for stmt in statements:
                if stmt:
                    await cursor.execute(stmt)

            duration = (datetime.datetime.now() - start_time).total_seconds()
            self.log(
                logging.INFO,
                f"SQL script executed (async), statements={len(statements)}, "
                f"duration_ms={duration * 1000:.2f}",
            )

        except OracleError as e:
            log_execution_error(self, e, None)
            self._handle_error(e)
        finally:
            await self._close_cursor_quietly(cursor)

    async def bulk_insert(self, options) -> 'QueryResult':
        """Insert multiple rows using Oracle-compatible single-row statements."""
        from rhosocial.activerecord.backend.base.operations import is_sql_expression

        if not options.rows:
            return QueryResult(affected_rows=0, data=[], duration=0.0, last_insert_id=None)

        if not self._connection:
            await self.connect()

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
            cursor = await self._get_cursor()

            for row in options.rows:
                if any(is_sql_expression(value) for value in row):
                    raise QueryError("Oracle bulk_insert does not support SQL expressions in row values")

                converted_params = self._convert_datetime_params(tuple(row))
                oracle_sql, _ = self._convert_placeholders_to_oracle(sql, converted_params)
                exec_params = list(converted_params)
                out_vars = []

                if options.returning_columns:
                    for col in options.returning_columns:
                        col_key = col if isinstance(col, str) else str(col)
                        col_lower = col_key.lower()
                        if col_lower in ('created_at', 'updated_at'):
                            out_var = cursor.var(oracledb.DB_TYPE_TIMESTAMP_TZ)
                        elif col_lower in ('time_val',):
                            out_var = cursor.var(oracledb.DB_TYPE_VARCHAR)
                        else:
                            out_var = await self._make_out_var_for_column_async(cursor, col_key)
                        out_vars.append(out_var)
                        exec_params.append(out_var)

                self._set_input_sizes_for_params(cursor, exec_params)
                await cursor.execute(oracle_sql, exec_params)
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
                await self._handle_auto_commit_if_needed()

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
            await self._close_cursor_quietly(cursor)

    async def _write_long_string_lobs_after_insert(
        self, table: str, pk_value, data: dict, column_mapping: Optional[dict]
    ) -> None:
        long_strings = {
            key: value for key, value in data.items()
            if isinstance(value, str) and len(value.encode('utf-8')) > 4000
        }
        if not long_strings:
            return

        reverse_mapping = {field: column for column, field in (column_mapping or {}).items()}
        cursor = await self._get_cursor()
        try:
            for key, value in long_strings.items():
                column = reverse_mapping.get(key, key)
                lob_var = cursor.var(oracledb.DB_TYPE_CLOB)
                table_sql = self._quote_identifier(table)
                column_sql = self._quote_identifier(column)
                # Use explicit Oracle positional binds: this cursor.execute call
                # does not go through _convert_placeholders_to_oracle(), so a
                # bare "?" would be treated as a literal and the binds rejected
                # with DPY-4009.
                await cursor.execute(
                    f"UPDATE {table_sql} SET {column_sql} = EMPTY_CLOB() "
                    f"WHERE id = :1 RETURNING {column_sql} INTO :2",
                    [pk_value, lob_var],
                )
                lob = lob_var.getvalue()
                if isinstance(lob, list) and len(lob) == 1:
                    lob = lob[0]
                await lob.write(value)
        finally:
            await self._close_cursor_quietly(cursor)

    async def insert(self, options) -> 'QueryResult':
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
        data = await self._coerce_datetime_for_text_columns(options)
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
            result = await self.execute(sql, params, options=exec_options)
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
                result = await self._execute_with_returning_into(
                    sql, params, options.returning_columns,
                    options.column_adapters, options.column_mapping,
                    is_insert=True,
                    options=exec_options,
                )
            finally:
                self._current_returning_table = None
        else:
            result = await self.execute(sql, params, options=exec_options)

        pk_value = result.data[0].get('id') if options.returning_columns and result.data else None
        if pk_value is not None:
            await self._write_long_string_lobs_after_insert(
                options.table, pk_value, options.data, options.column_mapping
            )

        if options.auto_commit:
            await self._handle_auto_commit_if_needed()

        return result

    async def update(self, options) -> 'QueryResult':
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
        data = await self._coerce_datetime_for_text_columns(options)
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
                return await self._execute_with_returning_into(
                    sql, params, options.returning_columns,
                    options.column_adapters, options.column_mapping,
                    is_insert=False,
                    options=exec_options,
                )
            finally:
                self._current_returning_table = None

        # Standard execution without RETURNING
        result = await self.execute(sql, params, options=exec_options)

        if options.auto_commit:
            await self._handle_auto_commit_if_needed()

        return result

    async def delete(self, options) -> 'QueryResult':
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
                return await self._execute_with_returning_into(
                    sql, params, options.returning_columns,
                    options.column_adapters, options.column_mapping,
                    is_insert=False,
                    options=exec_options,
                )
            finally:
                self._current_returning_table = None

        # Standard execution without RETURNING
        result = await self.execute(sql, params, options=exec_options)

        if options.auto_commit:
            await self._handle_auto_commit_if_needed()

        return result

    async def _execute_with_returning_into(self, sql: str, params: tuple, returning_columns: list,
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
            is_insert: ``True`` when the executed statement is an INSERT. See
                the synchronous ``OracleBackend._execute_with_returning_into``
                for the rationale — INSERT rowcount may report 0 and is
                promoted to 1; UPDATE/DELETE preserve a 0 rowcount so
                optimistic-lock detection still works.
        """
        from rhosocial.activerecord.backend.result import QueryResult

        params = unwrap_sensitive(params)
        log_execution_start(self, sql, params, options)

        if not self._connection:
            await self.connect()

        cursor = None
        start_time = datetime.datetime.now()

        try:
            cursor = await self._get_cursor()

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
                if col_lower in ('created_at', 'updated_at'):
                    # Use DB_TYPE_TIMESTAMP_TZ to preserve microseconds and timezone
                    out_var = cursor.var(oracledb.DB_TYPE_TIMESTAMP_TZ)
                elif col_lower in ('time_val',):
                    out_var = cursor.var(oracledb.DB_TYPE_VARCHAR)
                else:
                    out_var = await self._make_out_var_for_column_async(cursor, col_key)
                out_vars.append(out_var)
                exec_params.append(out_var)

            # Execute the SQL with input params and output variables
            self._set_input_sizes_for_params(cursor, exec_params)
            await cursor.execute(oracle_sql, exec_params)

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

            # RETURNING INTO bypasses execute(), so nothing has committed the
            # DML.  Mirror the sync helper and the core async contract: commit
            # when no explicit transaction encloses the statement.
            await self._handle_auto_commit_if_needed()
            return result

        except Exception as e:
            log_execution_error(self, e, options)
            if isinstance(e, DatabaseError):
                raise
            if isinstance(e, OracleError):
                self._handle_error(e)
            raise
        finally:
            await self._close_cursor_quietly(cursor)

    async def _make_out_var_for_column_async(self, cursor, column_name: str):
        """Async version of :meth:`OracleBackend._make_out_var_for_column`.

        Looks up the column in the currently-executing RETURNING INTO target
        table (set via ``_current_returning_table`` by ``insert``/``update``
        /``delete``/``bulk_insert``) and returns a ``cursor.var`` of the
        matching ``oracledb.DB_TYPE_*``.  Falls back to VARCHAR for unknown
        columns.
        """
        table_name = self._current_returning_table
        data_type = await self._lookup_oracle_data_type_async(table_name, column_name) if table_name else None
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


    @staticmethod
    def _returning_lookup_key(table_name: str, column_name: str) -> Tuple[str, str, str]:
        """Split an optional ``SCHEMA.TABLE`` qualifier into a lookup key."""
        raw_table = str(table_name)
        owner = ""
        if "." in raw_table:
            owner, _, raw_table = raw_table.partition(".")
        return owner.upper(), raw_table.upper(), str(column_name).upper()

    async def _lookup_oracle_data_type_async(self, table_name: str, column_name: str) -> Optional[str]:
        """Async version of :meth:`OracleBackend._lookup_oracle_data_type`."""
        cache = self._oracle_data_type_cache
        key = self._returning_lookup_key(table_name, column_name)
        if key in cache:
            return cache[key]
        if not self._connection:
            try:
                await self.connect()
            except Exception:
                return None
        try:
            cur = self._connection.cursor()
            try:
                self.dialect.get_parameter_placeholder()
                if key[0]:
                    await cur.execute(
                        "SELECT DATA_TYPE FROM ALL_TAB_COLUMNS "
                        "WHERE OWNER = :1 AND TABLE_NAME = :2 AND COLUMN_NAME = :3",
                        [key[0], key[1], key[2]],
                    )
                else:
                    await cur.execute(
                        "SELECT DATA_TYPE FROM USER_TAB_COLUMNS "
                        "WHERE TABLE_NAME = :1 AND COLUMN_NAME = :2",
                        [key[1], key[2]],
                    )
                row = await cur.fetchone()
                data_type = row[0].upper() if row and row[0] else None
                cache[key] = data_type
                return data_type
            finally:
                cur.close()
        except Exception as e:
            self.log(logging.WARNING, f"Failed to introspect column {key[0]}.{key[1]}.{key[2]}: {e}")
            cache[key] = None
            return None
