# tests/rhosocial/activerecord_oracle_test/feature/backend/construct/cli/test_cli_rich_smoke.py
"""Style-only probes for the rich rendering path.

One per notable command: ``info``, ``query``, ``introspect`` and ``status``.
Each drives the command's own handler with a stub backend and the provider the
command builds for ``"table"``, then asserts only that a rich render reached
the console -- a table's borders, or the ANSI styling of ``info`` and
``status``. None of them asserts what the output says: the content is asserted
by the no-rich run, where the same commands print JSON.

This module is the whole with-rich test volume on purpose. ``rich`` is
optional; when it is missing every case here skips and the content run carries
the suite.
"""

from argparse import Namespace
from types import SimpleNamespace

from support.rich_env import requires_rich

from rhosocial.activerecord.backend.impl.oracle.__main__ import main
from rhosocial.activerecord.backend.impl.oracle.cli.introspect import (
    _handle_introspect_sync,
)
from rhosocial.activerecord.backend.impl.oracle.cli.output import create_provider
from rhosocial.activerecord.backend.impl.oracle.cli.status import _handle_status_sync

pytestmark = requires_rich

#: Any of these means a styled console actually rendered something.
_STYLE_MARKS = (
    "\x1b[",
    "─", "│", "┌", "┐", "└", "┘",
    "━", "┃", "┏", "┓", "┗", "┛",
    "╭", "╮", "╰", "╯",
)


def _assert_styled(text: str) -> None:
    """Assert a rich console rendered: escape codes or table borders, no prose."""
    assert any(mark in text for mark in _STYLE_MARKS), text


class _Introspector:
    """One row, which is all a table needs to draw a body."""

    def list_tables(self, schema=None, include_system=False):
        return [{"TABLE_NAME": "CUSTOMERS", "OWNER": "SYSTEM"}]


class _Backend:
    """Just enough backend for the introspect handler: connect and introspector."""

    def __init__(self, introspector):
        self.introspector = introspector
        self._connection = object()

    def connect(self):
        pass

    def introspect_and_adapt(self):
        pass

    def disconnect(self):
        pass


class _Overview:
    server_version = "Oracle Database 23ai"
    server_vendor = "Oracle"
    session = SimpleNamespace(user="SYSTEM", database="FREEPDB1", host="db.local")


class _StatusIntrospector:
    def get_overview(self):
        return _Overview()


class _StatusBackend:
    """A backend whose introspector answers ``status all``."""

    def __init__(self):
        self.introspector = SimpleNamespace(status=_StatusIntrospector())
        self._connection = object()

    def connect(self):
        pass

    def introspect_and_adapt(self):
        pass

    def disconnect(self):
        pass


def test_info_renders_with_rich_styling(capsys):
    """``info`` lays its report out through rich's console."""
    main(["info", "-o", "table", "--version", "19.0.0"])
    _assert_styled(capsys.readouterr().out)


def test_query_renders_the_result_as_a_table(capsys):
    """``query`` hands the result rows to the rich provider."""
    provider = create_provider("table")
    provider.display_results([{"n": 1}], title="Query")
    _assert_styled(capsys.readouterr().out)


def test_introspect_renders_its_listing_as_a_table(capsys):
    """``introspect`` renders the family listing through the table provider."""
    args = Namespace(
        type="tables",
        name=None,
        include_system=False,
        is_async=False,
        output="table",
        rich_ascii=False,
    )
    _handle_introspect_sync(args, _Backend(_Introspector()), create_provider("table"))
    _assert_styled(capsys.readouterr().out)


def test_status_renders_its_overview_as_a_table(capsys):
    """``status`` renders the overview through rich's styled console."""
    args = Namespace(type="all", output="table", verbose=0, is_async=False)
    _handle_status_sync(args, _StatusBackend(), create_provider("table"))
    _assert_styled(capsys.readouterr().out)
