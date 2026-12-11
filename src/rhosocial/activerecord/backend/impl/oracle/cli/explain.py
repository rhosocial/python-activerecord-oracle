# src/rhosocial/activerecord/backend/impl/oracle/cli/explain.py
"""explain subcommand - Oracle adapter for the shared backend CLI.

The shared ``rhosocial.activerecord.backend.cli.explain`` owns the command,
input modes, explainability checks and exit codes. This module supplies the
Oracle connection flags and backend factories.

Oracle's backend ``execute`` recognises ``EXPLAIN PLAN FOR``, reads the rows
it writes to ``PLAN_TABLE``, and returns them as the result, so the shared
command sees ordinary plan rows. Oracle's async driver runs on the default
event loop, so the adapter deliberately omits ``run_coroutine``.
"""

from __future__ import annotations

import argparse
from typing import Any

from rhosocial.activerecord.backend.cli import explain as explain_cli
from rhosocial.activerecord.backend.impl.oracle.backend import OracleBackend
from rhosocial.activerecord.backend.impl.oracle.backend.async_backend import (
    AsyncOracleBackend,
)

from .connection import add_connection_args, resolve_connection_config_from_args

__all__ = ["OracleExplainCliAdapter", "create_parser", "handle"]


class OracleExplainCliAdapter:
    """Oracle's half of the shared explain command."""

    def add_connection_args(self, parser: argparse.ArgumentParser) -> None:
        """Add the Oracle connection flags to *parser*."""
        add_connection_args(parser)

    def open_sync_backend(self, args: argparse.Namespace) -> Any:
        """Return an unconnected Oracle backend for *args*."""
        return OracleBackend(
            connection_config=resolve_connection_config_from_args(args)
        )

    def open_async_backend(self, args: argparse.Namespace) -> Any:
        """Return an unconnected asynchronous Oracle backend for *args*."""
        return AsyncOracleBackend(
            connection_config=resolve_connection_config_from_args(args)
        )


_ADAPTER = OracleExplainCliAdapter()


def create_parser(subparsers):
    """Register the shared ``explain`` command with the Oracle adapter."""
    return explain_cli.register(subparsers, _ADAPTER)


def handle(args):
    """Run one ``explain`` command and translate its exit code to the shell."""
    explain_cli.run_or_exit(args, _ADAPTER)
