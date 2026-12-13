# tests/rhosocial/activerecord_oracle_test/feature/backend/construct/cli/test_cli_explain.py
"""Offline tests for Oracle's ``explain`` CLI adapter.

The shared ``rhosocial.activerecord.backend.cli.explain`` owns the command.
These tests pin the Oracle half: the parser surface and connection flags, the
sync/async backend factories, and that ``handle()`` drives the shared command
through the generated EXPLAIN SQL. No Oracle driver session is opened; the
backend classes are replaced with recorder doubles and the real dialect renders
the SQL.
"""

from __future__ import annotations

import argparse
import json
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from rhosocial.activerecord.backend.cli import explain as explain_cli
from rhosocial.activerecord.backend.impl.oracle.cli import explain as mod
from rhosocial.activerecord.backend.impl.oracle.dialect import OracleDialect
from rhosocial.activerecord.backend.schema import StatementType

#: Oracle's renderer prefixes every plan with EXPLAIN PLAN FOR.
_EXPLAIN_FOR = "EXPLAIN PLAN FOR "
_PLAN_ROW = {"OPERATION": "TABLE ACCESS", "OBJECT_NAME": "USERS"}


def build_parser():
    top = argparse.ArgumentParser(prog="oracle")
    subparsers = top.add_subparsers(dest="command")
    mod.create_parser(subparsers)
    return top


def parse(*argv):
    return build_parser().parse_args(["explain", *argv])


class _SyncBackend:
    """Records the SQL the shared command asks it to execute."""

    def __init__(self):
        self.dialect = OracleDialect(version=(23, 0, 0))
        self.executed = []
        self._connection = None

    def connect(self):
        self._connection = object()

    def introspect_and_adapt(self):
        pass

    def disconnect(self):
        self._connection = None

    def execute(self, sql, params, options=None):
        self.executed.append((sql, params, options))
        return SimpleNamespace(data=[dict(_PLAN_ROW)], duration=0.01, sql=sql)


class _AsyncBackend:
    """Async twin of :class:`_SyncBackend`."""

    def __init__(self):
        self.dialect = OracleDialect(version=(23, 0, 0))
        self.executed = []
        self._connection = None

    async def connect(self):
        self._connection = object()

    async def introspect_and_adapt(self):
        pass

    async def disconnect(self):
        self._connection = None

    async def execute(self, sql, params, options=None):
        self.executed.append((sql, params, options))
        return SimpleNamespace(data=[dict(_PLAN_ROW)], duration=0.01, sql=sql)


class TestExplainParser:
    def test_defaults(self):
        args = parse()
        assert args.output == "table"
        assert args.sql is None
        assert args.file is None
        assert args.named_query is None
        assert args.analyze is False
        assert args.verbose is False
        assert args.costs == "on"
        assert args.plan_format is None
        assert args.dry_run is False
        assert args.force is False
        assert args.params == []
        assert args.log_level == "INFO"
        assert args.rich_ascii is False
        assert args.is_async is False
        assert args.host == "localhost"
        assert args.port == 1521
        assert args.service == "ORCL"
        assert args.mode == "thin"

    def test_sql_is_an_optional_positional(self):
        assert parse("SELECT 1 FROM DUAL").sql == "SELECT 1 FROM DUAL"

    def test_explain_flags(self):
        args = parse(
            "--analyze",
            "--verbose",
            "--costs",
            "off",
            "--buffers",
            "--timing",
            "--settings",
            "--wal",
            "--plan-format",
            "json",
            "--dry-run",
            "--force",
            "--param",
            "id=7",
            "--named-query",
            "myapp.queries.select",
            "--log-level",
            "DEBUG",
            "--rich-ascii",
        )
        assert args.analyze is True
        assert args.verbose is True
        assert args.costs == "off"
        assert args.buffers is True
        assert args.timing is True
        assert args.settings is True
        assert args.wal is True
        assert args.plan_format == "json"
        assert args.dry_run is True
        assert args.force is True
        assert args.params == ["id=7"]
        assert args.named_query == "myapp.queries.select"
        assert args.log_level == "DEBUG"
        assert args.rich_ascii is True

    def test_output_and_file_flags(self):
        assert parse("-o", "json", "-f", "q.sql").output == "json"
        assert parse("-f", "q.sql").file == "q.sql"

    def test_oracle_connection_flags(self):
        args = parse(
            "--host",
            "db.example",
            "--port",
            "1522",
            "--service",
            "PROD",
            "--user",
            "app",
            "--password",
            "secret",
            "--async",
            "--mode",
            "thick",
        )
        assert args.host == "db.example"
        assert args.port == 1522
        assert args.service == "PROD"
        assert args.user == "app"
        assert args.password == "secret"
        assert args.is_async is True
        assert args.mode == "thick"

    def test_unknown_output_is_rejected(self):
        with pytest.raises(SystemExit) as exc:
            parse("-o", "yaml")
        assert exc.value.code == 2


class TestExplainAdapter:
    def test_sync_factory_uses_the_resolved_connection(self, monkeypatch):
        backend_cls = MagicMock()
        monkeypatch.setattr(mod, "OracleBackend", backend_cls)
        monkeypatch.setattr(mod, "resolve_connection_config_from_args", lambda args: "CFG")
        assert mod._ADAPTER.open_sync_backend(parse()) is backend_cls.return_value
        backend_cls.assert_called_once_with(connection_config="CFG")

    def test_asynchronous_factory_uses_the_resolved_connection(self, monkeypatch):
        backend_cls = MagicMock()
        monkeypatch.setattr(mod, "AsyncOracleBackend", backend_cls)
        monkeypatch.setattr(mod, "resolve_connection_config_from_args", lambda args: "CFG")
        assert mod._ADAPTER.open_async_backend(parse()) is backend_cls.return_value
        backend_cls.assert_called_once_with(connection_config="CFG")

    def test_default_event_loop_is_used(self):
        """Oracle's thin driver needs no selector-loop helper on Windows."""
        assert not hasattr(mod._ADAPTER, "run_coroutine")


class TestExplainHandleDispatch:
    def _patch_sync_backend(self, monkeypatch, backend):
        monkeypatch.setattr(mod, "OracleBackend", lambda **kwargs: backend)
        monkeypatch.setattr(mod, "resolve_connection_config_from_args", lambda args: "CFG")

    def _patch_async_backend(self, monkeypatch, backend):
        monkeypatch.setattr(mod, "AsyncOracleBackend", lambda **kwargs: backend)
        monkeypatch.setattr(mod, "resolve_connection_config_from_args", lambda args: "CFG")

    def test_sync_handle_writes_and_reads_the_plan(self, monkeypatch, capsys):
        backend = _SyncBackend()
        self._patch_sync_backend(monkeypatch, backend)

        mod.handle(parse("-o", "json", "SELECT * FROM users"))

        sql, params, options = backend.executed[0]
        assert sql == "EXPLAIN PLAN FOR SELECT * FROM users"
        assert params == ()
        assert options.stmt_type is StatementType.EXPLAIN
        assert json.loads(capsys.readouterr().out) == [_PLAN_ROW]

    def test_handle_writes_and_reads_the_plan_when_async(self, monkeypatch, capsys):
        backend = _AsyncBackend()
        self._patch_async_backend(monkeypatch, backend)

        mod.handle(parse("--async", "-o", "json", "SELECT * FROM users"))

        sql, params, options = backend.executed[0]
        assert sql == "EXPLAIN PLAN FOR SELECT * FROM users"
        assert params == ()
        assert options.stmt_type is StatementType.EXPLAIN
        assert json.loads(capsys.readouterr().out) == [_PLAN_ROW]

    def test_dry_run_prints_sql_and_executes_nothing(self, monkeypatch, capsys):
        backend = _SyncBackend()
        self._patch_sync_backend(monkeypatch, backend)

        code = explain_cli.run(parse("--dry-run", "SELECT * FROM users"), mod._ADAPTER)

        assert code == explain_cli.EXIT_ACTION
        output = capsys.readouterr().out
        assert output.startswith(_EXPLAIN_FOR)
        assert "SELECT * FROM users" in output
        assert "Params: ()" in output
        assert backend.executed == []

    def test_unsupported_options_are_refused_by_the_dialect(self, monkeypatch, capsys):
        backend = _SyncBackend()
        self._patch_sync_backend(monkeypatch, backend)

        code = explain_cli.run(parse("--analyze", "SELECT * FROM users"), mod._ADAPTER)

        assert code == explain_cli.EXIT_REFUSED
        assert "EXPLAIN ANALYZE" in capsys.readouterr().err
        assert backend.executed == []

    def test_handle_translates_a_non_zero_exit_to_system_exit(self, monkeypatch):
        with monkeypatch.context() as patch_context:
            patch_context.setattr(mod.explain_cli, "run", lambda args, adapter, out=None: 4)
            with pytest.raises(SystemExit) as exc:
                mod.handle(parse())
        assert exc.value.code == 4
