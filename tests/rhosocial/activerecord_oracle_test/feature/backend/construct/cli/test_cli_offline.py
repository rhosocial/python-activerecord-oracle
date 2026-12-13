# tests/rhosocial/activerecord_oracle_test/feature/backend/construct/cli/test_cli_offline.py
"""Connectionless unit tests for the Oracle CLI helper modules.

No driver, session or network is involved: backends, output providers and the
I/O seams are replaced with mocks, while the argument parsers and pure helpers
are the real production objects.  Every sync path has an async twin in Oracle's
native driver, so the async handlers are exercised with ``AsyncMock`` too.
"""

import argparse
import asyncio
from dataclasses import dataclass
from enum import Enum
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock, mock_open, patch

import pytest

from rhosocial.activerecord.backend.dialect.exceptions import DialectNotAdaptedException
from rhosocial.activerecord.backend.errors import ConnectionError, QueryError
from rhosocial.activerecord.backend.impl.oracle.cli import (
    introspect,
    named_expression,
    query,
)
from rhosocial.activerecord.backend.options import StatementType

from support.rich_env import no_rich

#: Content assertions belong to the no-rich run: with rich the same command
#: renders a table, so asserting the text there would only re-read the renderer.
#: The style-only side is ``test_cli_rich_smoke.py``.
pytestmark = no_rich


# ---------------------------------------------------------------------------
# Shared helpers
# ---------------------------------------------------------------------------


def _make_parser(module: Any) -> argparse.ArgumentParser:
    top = argparse.ArgumentParser()
    module.create_parser(top.add_subparsers(dest="command"))
    return top


def _info_args(**overrides: Any) -> SimpleNamespace:
    """A namespace carrying every flag the query handlers read."""
    values = dict(
        output="json",
        rich_ascii=False,
        verbose=0,
        version=None,
        named_connection=None,
        host="localhost",
        port=1521,
        service="ORCL",
        user="system",
        password="",
        connection_params=[],
        is_async=False,
    )
    values.update(overrides)
    return SimpleNamespace(**values)


# ===========================================================================
# query.py
# ===========================================================================


class TestQueryParser:
    def test_defaults(self) -> None:
        args = _make_parser(query).parse_args(["query", "SELECT 1 FROM DUAL"])
        assert args.output == "table"
        assert args.log_level == "INFO"
        assert args.rich_ascii is False
        assert args.sql == "SELECT 1 FROM DUAL"
        assert args.file is None
        assert args.is_async is False

    def test_file_and_async_flags(self) -> None:
        args = _make_parser(query).parse_args(
            ["query", "-f", "q.sql", "--async", "-o", "json", "--log-level", "DEBUG"]
        )
        assert args.sql is None
        assert args.file == "q.sql"
        assert args.is_async is True
        assert args.output == "json"
        assert args.log_level == "DEBUG"

    def test_invalid_output_rejected(self) -> None:
        with pytest.raises(SystemExit):
            _make_parser(query).parse_args(["query", "x", "-o", "excel"])


class TestQueryStatementType:
    @pytest.mark.parametrize(
        "sql,expected",
        [
            ("SELECT 1 FROM DUAL", StatementType.DQL),
            ("  select * from t", StatementType.DQL),
            ("INSERT INTO t VALUES (1)", StatementType.DQL),
            ("CREATE TABLE t (id NUMBER)", StatementType.DDL),
            ("create table t (id NUMBER)", StatementType.DDL),
            ("ALTER TABLE t ADD (x NUMBER)", StatementType.DDL),
            ("DROP TABLE t CASCADE CONSTRAINTS", StatementType.DDL),
            ("TRUNCATE TABLE t", StatementType.DDL),
            ("COMMENT ON TABLE t IS 'x'", StatementType.DDL),
            ("RENAME t TO u", StatementType.DDL),
            ("GRANT SELECT ON t TO u", StatementType.DDL),
            ("REVOKE SELECT ON t FROM u", StatementType.DDL),
            ("-- leading comment\nCREATE TABLE t (id NUMBER)", StatementType.DDL),
            ("/* block comment */ DROP TABLE t", StatementType.DDL),
            ("/* unterminated", StatementType.DQL),
            ("-- only a comment", StatementType.DQL),
            ("", StatementType.DQL),
        ],
    )
    def test_statement_type(self, sql: str, expected: StatementType) -> None:
        assert query._statement_type(sql) is expected


class TestQueryHandle:
    def test_invalid_log_level(self) -> None:
        with pytest.raises(ValueError, match="Invalid log level"):
            query.handle(_info_args(output="json", log_level="LOUD", sql="SELECT 1"))

    def test_no_sql_exits(self) -> None:
        args = _info_args(output="json", log_level="INFO", sql=None, file=None, rich_ascii=False)
        stdin = MagicMock()
        stdin.isatty.return_value = True
        with patch.object(query.sys, "stdin", stdin), pytest.raises(SystemExit) as exc:
            query.handle(args)
        assert exc.value.code == 1

    def test_stdin_source(self) -> None:
        args = _info_args(output="json", log_level="INFO", sql=None, file=None, rich_ascii=False)
        stdin = MagicMock()
        stdin.isatty.return_value = False
        stdin.read.return_value = "SELECT 99 FROM DUAL"
        with (
            patch.object(query.sys, "stdin", stdin),
            patch.object(query, "resolve_connection_config_from_args", return_value=object()),
            patch.object(query, "create_provider", return_value=MagicMock()),
            patch.object(query, "_execute_query_sync") as sync,
        ):
            query.handle(args)
        assert sync.call_args.args[0] == "SELECT 99 FROM DUAL"

    def test_file_not_found_exits(self) -> None:
        args = _info_args(
            output="json", log_level="INFO", sql=None, file="missing.sql", rich_ascii=False
        )
        with patch("builtins.open", side_effect=FileNotFoundError), pytest.raises(SystemExit) as exc:
            query.handle(args)
        assert exc.value.code == 1

    def test_file_source(self) -> None:
        args = _info_args(
            output="json", log_level="INFO", sql=None, file="q.sql", rich_ascii=False
        )
        with (
            patch("builtins.open", mock_open(read_data="SELECT 7 FROM DUAL")),
            patch.object(query, "resolve_connection_config_from_args", return_value=object()),
            patch.object(query, "create_provider", return_value=MagicMock()),
            patch.object(query, "_execute_query_sync") as sync,
        ):
            query.handle(args)
        assert sync.call_args.args[0].strip() == "SELECT 7 FROM DUAL"

    def test_sync_dispatch(self) -> None:
        args = _info_args(output="json", log_level="INFO", sql="SELECT 1", rich_ascii=False)
        args.is_async = False
        with (
            patch.object(query, "resolve_connection_config_from_args", return_value=object()),
            patch.object(query, "create_provider", return_value=MagicMock()),
            patch.object(query, "_execute_query_sync") as sync,
            patch.object(query, "OracleBackend") as backend_cls,
        ):
            query.handle(args)
        sync.assert_called_once()
        assert sync.call_args.kwargs == {"use_ascii": False}
        backend_cls.assert_called_once()

    def test_async_dispatch(self) -> None:
        args = _info_args(output="json", log_level="INFO", sql="SELECT 1", rich_ascii=True)
        args.is_async = True

        def _run(coro: Any) -> None:
            loop = asyncio.new_event_loop()
            try:
                loop.run_until_complete(coro)
            finally:
                loop.close()

        with (
            patch.object(query, "resolve_connection_config_from_args", return_value=object()),
            patch.object(query, "create_provider", return_value=MagicMock()),
            patch.object(query.asyncio, "run", side_effect=_run),
            patch.object(query, "_execute_query_async", new_callable=AsyncMock) as async_exec,
            patch.object(query, "AsyncOracleBackend") as backend_cls,
        ):
            query.handle(args)
        async_exec.assert_awaited_once()
        assert async_exec.call_args.kwargs == {"use_ascii": True}
        backend_cls.assert_called_once()


class TestQueryExecution:
    @staticmethod
    def _result(data: Any = None) -> SimpleNamespace:
        return SimpleNamespace(affected_rows=3, duration=0.25, data=data)

    def _sync_backend(self, result: Any = None, error: Exception | None = None) -> MagicMock:
        backend = MagicMock()
        backend._connection = object()
        if error is not None:
            backend.execute.side_effect = error
        else:
            backend.execute.return_value = result if result is not None else self._result()
        return backend

    def test_sync_success_with_data(self) -> None:
        backend = self._sync_backend(result=self._result(data=[{"ID": 1}]))
        provider = MagicMock()
        query._execute_query_sync("SQL", backend, provider, use_ascii=False)
        provider.display_query.assert_called_once_with("SQL", is_async=False)
        provider.display_success.assert_called_once_with(3, 0.25)
        provider.display_results.assert_called_once_with([{"ID": 1}], use_ascii=False)
        backend.disconnect.assert_called_once()
        provider.display_disconnect.assert_called_once_with(is_async=False)

    def test_sync_ddl_is_executed_as_ddl(self) -> None:
        backend = self._sync_backend()
        query._execute_query_sync("DROP TABLE t CASCADE CONSTRAINTS", backend, MagicMock())
        options = backend.execute.call_args.kwargs["options"]
        assert options.stmt_type is StatementType.DDL

    def test_sync_select_is_executed_as_dql(self) -> None:
        backend = self._sync_backend()
        query._execute_query_sync("SELECT 1 FROM DUAL", backend, MagicMock())
        options = backend.execute.call_args.kwargs["options"]
        assert options.stmt_type is StatementType.DQL

    def test_sync_no_result(self) -> None:
        backend = self._sync_backend(result=None)
        backend.execute.return_value = None
        provider = MagicMock()
        query._execute_query_sync("SQL", backend, provider)
        provider.display_no_result_object.assert_called_once()

    def test_sync_result_without_data(self) -> None:
        backend = self._sync_backend(result=self._result(data=None))
        provider = MagicMock()
        query._execute_query_sync("SQL", backend, provider)
        provider.display_no_data.assert_called_once()

    @pytest.mark.parametrize(
        "error,method",
        [
            (ConnectionError("ORA-01017"), "display_connection_error"),
            (QueryError("ORA-00942"), "display_query_error"),
            (RuntimeError("boom"), "display_unexpected_error"),
        ],
    )
    def test_sync_error_paths(self, error: Exception, method: str) -> None:
        backend = self._sync_backend(error=error)
        provider = MagicMock()
        with pytest.raises(SystemExit) as exc:
            query._execute_query_sync("SQL", backend, provider)
        assert exc.value.code == 1
        getattr(provider, method).assert_called_once()
        backend.disconnect.assert_called_once()

    def test_sync_no_disconnect_without_connection(self) -> None:
        backend = self._sync_backend()
        backend._connection = None
        provider = MagicMock()
        query._execute_query_sync("SQL", backend, provider)
        backend.disconnect.assert_not_called()

    async def test_async_success_with_data(self) -> None:
        backend = MagicMock()
        backend._connection = object()
        backend.connect = AsyncMock()
        backend.execute = AsyncMock(return_value=self._result(data=[{"ID": 2}]))
        backend.disconnect = AsyncMock()
        provider = MagicMock()
        await query._execute_query_async("SQL", backend, provider, use_ascii=True)
        provider.display_success.assert_called_once_with(3, 0.25)
        provider.display_results.assert_called_once_with([{"ID": 2}], use_ascii=True)
        backend.disconnect.assert_awaited_once()
        provider.display_disconnect.assert_called_once_with(is_async=True)

    async def test_async_ddl_is_executed_as_ddl(self) -> None:
        backend = MagicMock()
        backend._connection = object()
        backend.connect = AsyncMock()
        backend.execute = AsyncMock(return_value=self._result())
        backend.disconnect = AsyncMock()
        await query._execute_query_async("CREATE TABLE t (id NUMBER)", backend, MagicMock())
        options = backend.execute.call_args.kwargs["options"]
        assert options.stmt_type is StatementType.DDL

    async def test_async_no_result(self) -> None:
        backend = MagicMock()
        backend._connection = object()
        backend.connect = AsyncMock()
        backend.execute = AsyncMock(return_value=None)
        backend.disconnect = AsyncMock()
        provider = MagicMock()
        await query._execute_query_async("SQL", backend, provider)
        provider.display_no_result_object.assert_called_once()

    @pytest.mark.parametrize(
        "error,method",
        [
            (ConnectionError("ORA-01017"), "display_connection_error"),
            (QueryError("ORA-00942"), "display_query_error"),
            (RuntimeError("boom"), "display_unexpected_error"),
        ],
    )
    async def test_async_error_paths(self, error: Exception, method: str) -> None:
        backend = MagicMock()
        backend._connection = object()
        backend.connect = AsyncMock()
        backend.execute = AsyncMock(side_effect=error)
        backend.disconnect = AsyncMock()
        provider = MagicMock()
        with pytest.raises(SystemExit) as exc:
            await query._execute_query_async("SQL", backend, provider)
        assert exc.value.code == 1
        getattr(provider, method).assert_called_once()
        backend.disconnect.assert_awaited_once()


# ===========================================================================
# named_expression.py
# ===========================================================================


class TestNamedExpression:
    def test_create_parser(self) -> None:
        args = _make_parser(named_expression).parse_args(["named-expression"])
        assert args.dialect_version is None
        assert args.output == "table"
        assert args.rich_ascii is False
        assert hasattr(args, "is_async")

    def _args(self, **overrides: Any) -> SimpleNamespace:
        values = dict(
            output="json",
            rich_ascii=False,
            dialect_version="23.0.0",
            is_async=False,
            named_connection=None,
            host="localhost",
            port=1521,
            service="ORCL",
            user="system",
            password="",
            connection_params=[],
        )
        values.update(overrides)
        return SimpleNamespace(**values)

    def test_sync_handle_wires_callbacks(self) -> None:
        captured: dict = {}

        def fake_handle(args: Any, provider: Any, **kwargs: Any) -> None:
            captured.update(kwargs)

        backend = MagicMock()
        with (
            patch(
                "rhosocial.activerecord.backend.named_expression.cli.handle_named_expression",
                fake_handle,
            ),
            patch.object(named_expression, "create_provider", return_value=MagicMock()),
            patch.object(
                named_expression, "resolve_connection_config_from_args", return_value=object()
            ),
            patch.object(named_expression, "OracleBackend", return_value=backend),
        ):
            named_expression.handle(self._args())

            assert {
                "backend_factory",
                "get_dialect",
                "execute_query",
                "disconnect",
                "create_dialect",
            } <= set(captured)
            assert "backend_async_factory" not in captured

            # Exercise the closures themselves while the patches are active.
            assert captured["create_dialect"]().version == (23, 0, 0)
            assert captured["backend_factory"]() is backend
            backend.connect.assert_called_once()
            backend.introspect_and_adapt.assert_called_once()
            assert captured["get_dialect"](backend) is backend.dialect
            captured["execute_query"]("SQL", (), StatementType.DQL)
            assert backend.execute.call_args.kwargs["options"].stmt_type is StatementType.DQL
            captured["disconnect"]()
            backend.disconnect.assert_called_once()

    async def test_async_handle_wires_callbacks(self) -> None:
        captured: dict = {}

        def fake_handle(args: Any, provider: Any, **kwargs: Any) -> None:
            captured.update(kwargs)

        backend = MagicMock()
        backend.connect = MagicMock()
        backend.introspect_and_adapt = MagicMock()
        backend.disconnect = AsyncMock()
        backend.execute = AsyncMock()
        with (
            patch(
                "rhosocial.activerecord.backend.named_expression.cli.handle_named_expression",
                fake_handle,
            ),
            patch.object(named_expression, "create_provider", return_value=MagicMock()),
            patch.object(
                named_expression, "resolve_connection_config_from_args", return_value=object()
            ),
            patch.object(named_expression, "AsyncOracleBackend", return_value=backend),
        ):
            named_expression.handle(self._args(is_async=True))

            assert {
                "backend_async_factory",
                "get_dialect_async",
                "execute_query_async",
                "disconnect_async",
                "create_dialect",
            } <= set(captured)

            assert await captured["get_dialect_async"](backend) is backend.dialect
            factory = captured["backend_async_factory"]()
            assert factory is backend
            await captured["execute_query_async"]("SQL", (), StatementType.DQL)
            assert backend.execute.await_count == 1
            await captured["disconnect_async"]()
            backend.disconnect.assert_awaited_once()

    def test_create_dialect_without_version(self) -> None:
        captured: dict = {}
        with (
            patch(
                "rhosocial.activerecord.backend.named_expression.cli.handle_named_expression",
                lambda args, provider, **kwargs: captured.update(kwargs),
            ),
            patch.object(named_expression, "create_provider", return_value=MagicMock()),
        ):
            named_expression.handle(self._args(dialect_version=None))
        with pytest.raises(DialectNotAdaptedException):
            _ = captured["create_dialect"]().version


# ===========================================================================
# introspect.py helpers
# ===========================================================================


class _Colour(Enum):
    RED = "red"
    BLUE = "blue"


@dataclass
class _Row:
    name: str
    count: int


class _Model:
    def model_dump(self, mode: str = "python") -> dict:
        if mode == "json":
            raise TypeError("no json mode")
        return {"name": "x"}


class TestIntrospectSerialization:
    def test_none_and_primitives(self) -> None:
        assert introspect._serialize_for_output(None) is None
        assert introspect._serialize_for_output("x") == "x"
        assert introspect._serialize_for_output(5) == 5
        assert introspect._serialize_for_output(1.5) == 1.5
        assert introspect._serialize_for_output(True) is True

    def test_containers_and_enum(self) -> None:
        assert introspect._serialize_for_output([1, _Colour.RED]) == [1, "red"]
        assert introspect._serialize_for_output((1, 2)) == [1, 2]
        assert introspect._serialize_for_output({"c": _Colour.BLUE}) == {"c": "blue"}

    def test_dataclass(self) -> None:
        assert introspect._serialize_for_output(_Row("x", 2)) == {"name": "x", "count": 2}

    def test_model_dump_fallback(self) -> None:
        assert introspect._serialize_for_output(_Model()) == {"name": "x"}

    def test_model_dump_json_mode(self) -> None:
        class JsonModel(_Model):
            def model_dump(self, mode: str = "python") -> dict:
                return {"mode": mode}

        assert introspect._serialize_for_output(JsonModel()) == {"mode": "json"}

    def test_arbitrary_object_becomes_string(self) -> None:
        assert introspect._serialize_for_output(object()) != ""

    def test_value_sample_rows_adds_source(self) -> None:
        rows = introspect._value_sample_rows([{"value": "A", "count": 3}])
        assert rows[0]["source"] == "aggregate"
        assert rows[0]["value"] == "A"

    def test_value_sample_rows_empty_and_non_dict(self) -> None:
        assert introspect._value_sample_rows([]) == []
        assert introspect._value_sample_rows(["raw"]) == ["raw"]


class TestIntrospectArgumentGuards:
    def test_unknown_type_name_is_ignored(self) -> None:
        introspect._validate_name(argparse.Namespace(type="not-a-type", name="x"))

    @pytest.mark.parametrize("itype", ["tables", "database"])
    def test_forbidden_name_exits(self, itype: str, capsys: pytest.CaptureFixture) -> None:
        with pytest.raises(SystemExit) as exc:
            introspect._validate_name(argparse.Namespace(type=itype, name="x"))
        assert exc.value.code == 2
        assert "takes no name" in capsys.readouterr().err

    def test_join_coverage_noun(self, capsys: pytest.CaptureFixture) -> None:
        with pytest.raises(SystemExit) as exc:
            introspect._validate_name(
                argparse.Namespace(type="join-coverage", name=None)
            )
        assert exc.value.code == 1
        assert "Left table name" in capsys.readouterr().err

    @pytest.mark.parametrize(
        "kwargs",
        [
            {"type": "tables", "column": "c"},
            {"type": "tables", "right_table": "t"},
            {"type": "value-samples", "right_column": "c"},
        ],
    )
    def test_unused_flags_exit(
        self, kwargs: dict, capsys: pytest.CaptureFixture
    ) -> None:
        args = argparse.Namespace(**kwargs)
        with pytest.raises(SystemExit) as exc:
            introspect._refuse_unused_arguments(args)
        assert exc.value.code == 2
        assert "does not take" in capsys.readouterr().err

    @pytest.mark.parametrize(
        "kwargs",
        [
            {"type": "value-samples", "column": "c"},
            {"type": "join-coverage", "column": "c", "right_table": "t", "right_column": "rc"},
            {"type": "tables"},
        ],
    )
    def test_allowed_flags_pass(self, kwargs: dict) -> None:
        introspect._refuse_unused_arguments(argparse.Namespace(**kwargs))

    def test_capability_gate(self, capsys: pytest.CaptureFixture) -> None:
        backend = SimpleNamespace(
            dialect=SimpleNamespace(supports_trigger_introspection=lambda: False)
        )
        args = argparse.Namespace(type="triggers")
        with patch.object(
            introspect,
            "_TYPE_CAPABILITIES",
            {"triggers": "supports_trigger_introspection"},
        ):
            with pytest.raises(SystemExit) as exc:
                introspect._require_capability(backend, args)
        assert exc.value.code == 2
        assert "not supported by this server" in capsys.readouterr().err

    def test_capability_gate_allows(self) -> None:
        backend = SimpleNamespace(
            dialect=SimpleNamespace(supports_trigger_introspection=lambda: True)
        )
        args = argparse.Namespace(type="triggers")
        with patch.object(
            introspect,
            "_TYPE_CAPABILITIES",
            {"triggers": "supports_trigger_introspection"},
        ):
            introspect._require_capability(backend, args)

    def test_capability_gate_without_switch_or_dialect(self) -> None:
        introspect._require_capability(object(), argparse.Namespace(type="unknown"))
        introspect._require_capability(
            object(), argparse.Namespace(type="triggers")
        )


class TestIntrospectParser:
    def test_defaults(self) -> None:
        args = _make_parser(introspect).parse_args(["introspect", "tables"])
        assert args.type == "tables"
        assert args.name is None
        assert args.output == "table"
        assert args.rich_ascii is False
        assert args.include_system is False
        assert args.column is None
        assert args.right_table is None
        assert args.right_column is None
        assert args.is_async is False

    def test_optional_flags(self) -> None:
        args = _make_parser(introspect).parse_args(
            ["introspect", "value-samples", "customers", "--column", "status", "-o", "json"]
        )
        assert args.name == "customers"
        assert args.column == "status"
        assert args.output == "json"

    def test_invalid_type_rejected(self) -> None:
        with pytest.raises(SystemExit):
            _make_parser(introspect).parse_args(["introspect", "grants"])
