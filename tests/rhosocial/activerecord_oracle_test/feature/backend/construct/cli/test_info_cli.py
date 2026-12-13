# tests/rhosocial/activerecord_oracle_test/feature/backend/construct/cli/test_info_cli.py
"""The Oracle ``info`` command speaks the shared vocabulary.

The command itself is the shared implementation; this module asserts the
Oracle adapter fills its five slots correctly and that the contract a caller
relies on holds: the default card stays short, a named section prints only
itself, the JSON envelope carries exactly the requested sections, a filter
that selects nothing is reported rather than dropped, and an unknown section
is a usage error.

Everything here is offline. A bare invocation must never open a session, so
the report-only path is exercised with the real connection flags and its
``connected`` answer is checked; the one test that names a server patches the
backend factory instead.
"""

from __future__ import annotations

import argparse
import json
from unittest.mock import MagicMock, patch

import pytest

from rhosocial.activerecord.backend.cli import info as info_cli
from rhosocial.activerecord.backend.cli import partition as partition_cli
from rhosocial.activerecord.backend.impl.oracle.cli import info as info_mod
from rhosocial.activerecord.backend.impl.oracle.dialect import OracleDialect

pytestmark = [pytest.mark.feature]


@pytest.fixture
def parser():
    root = argparse.ArgumentParser()
    subparsers = root.add_subparsers(dest="command", required=True)
    info_mod.create_parser(subparsers)
    return root


def _run(parser, capsys, argv):
    args = parser.parse_args(["info", *argv])
    code = info_mod.handle(args)
    return code, capsys.readouterr().out


def _json(parser, capsys, argv):
    code, output = _run(parser, capsys, [*argv, "-o", "json"])
    assert code == info_cli.EXIT_ACTION
    return json.loads(output)


# ---------------------------------------------------------------------------
# the adapter's mapping
# ---------------------------------------------------------------------------
def test_every_family_group_names_protocols():
    families = info_mod.ADAPTER.protocol_families()
    assert families
    for name, protocols in families.items():
        assert protocols, f"{name} is empty"


def test_vendor_protocols_are_oracle_own():
    vendor = info_mod.ADAPTER.vendor_protocols()
    assert vendor
    assert all(
        protocol.__module__.startswith("rhosocial.activerecord.backend.impl.oracle.")
        for protocol in vendor
    )


def test_a_vendor_protocol_is_not_repeated_as_a_family_member():
    vendor = set(info_mod.ADAPTER.vendor_protocols())
    families = info_mod.ADAPTER.protocol_families()
    repeated = {
        protocol for protocols in families.values() for protocol in protocols if protocol in vendor
    }
    assert not repeated


# ---------------------------------------------------------------------------
# the default identity card
# ---------------------------------------------------------------------------
def test_the_default_card_is_short_and_identifies_the_backend(parser, capsys):
    code, output = _run(parser, capsys, [])
    assert code == info_cli.EXIT_ACTION
    lines = [line for line in output.splitlines() if line.strip()]
    assert len(lines) <= 10, "the identity card must stay short:\n" + output
    for label in (
        "backend:",
        "dialect:",
        "version:",
        "connection:",
        "protocol families:",
        "capability groups:",
        "partition:",
    ):
        assert label in output, f"the card omits {label}:\n{output}"


def test_the_card_version_is_simulated_without_a_server(parser, capsys):
    code, output = _run(parser, capsys, [])
    assert code == info_cli.EXIT_ACTION
    assert "simulated" in output


def test_the_card_as_json_is_one_identity_object(parser, capsys):
    card = _json(parser, capsys, [])
    assert set(card) == {"backend", "dialect", "version", "connection", "counts", "partition"}
    assert card["backend"] == "Oracle"
    assert card["connection"]["connected"] is False
    assert card["counts"]["protocol_families"] == len(info_mod.ADAPTER.protocol_families()) + (
        1 if info_mod.ADAPTER.vendor_protocols() else 0
    )


# ---------------------------------------------------------------------------
# named sections
# ---------------------------------------------------------------------------
@pytest.mark.parametrize("section", info_cli.SECTIONS)
def test_each_named_section_prints_something(parser, capsys, section):
    code, output = _run(parser, capsys, [section])
    assert code == info_cli.EXIT_ACTION
    assert output.strip(), f"{section} printed nothing"


def test_the_version_section_reports_the_tuple_and_source(parser, capsys):
    section = _json(parser, capsys, ["version"])["version"]
    assert section["source"] == "simulated"
    assert len(section["tuple"]) == 3
    assert section["version"] == ".".join(str(part) for part in section["tuple"])


def test_version_override_wins(parser, capsys):
    section = _json(parser, capsys, ["version", "--version", "9.8.7"])["version"]
    assert section == {"version": "9.8.7", "tuple": [9, 8, 7], "source": "simulated"}


def test_the_connection_section_reports_the_target_without_secrets(parser, capsys):
    connection = _json(parser, capsys, ["connection", "--password", "s3cret"])["connection"]
    assert connection["target"]
    assert "password" not in connection
    assert "s3cret" not in json.dumps(connection)


def test_the_json_envelope_holds_only_the_requested_sections(parser, capsys):
    payload = _json(parser, capsys, ["connection", "version"])
    assert list(payload) == [
        "version",
        "connection",
    ], "sections must print in canonical order and nothing else may appear"


@pytest.mark.parametrize("argv", (["all"], ["--all"]))
def test_all_expands_to_every_section(parser, capsys, argv):
    payload = _json(parser, capsys, argv)
    assert list(payload) == list(info_cli.SECTIONS)


@pytest.mark.parametrize("argv", (["bogus"], ["--bogus"]))
def test_an_unknown_section_or_flag_is_a_usage_error(parser, argv):
    with pytest.raises(SystemExit) as excinfo:
        parser.parse_args(["info", *argv])
    assert excinfo.value.code == 2


# ---------------------------------------------------------------------------
# capabilities and protocols
# ---------------------------------------------------------------------------
def test_a_capability_group_can_be_selected(parser, capsys):
    full = _json(parser, capsys, ["capabilities"])["capabilities"]
    group = next(iter(full["groups"]))
    selected = _json(parser, capsys, ["capabilities", "--group", group])["capabilities"]
    assert list(selected["groups"]) == [group]
    assert selected["missing_groups"] == []
    assert selected["totals"]["groups"] == 1


def test_an_unknown_capability_group_is_reported_not_dropped(parser, capsys):
    code, output = _run(parser, capsys, ["capabilities", "--group", "generic:not-a-group"])
    assert code == info_cli.EXIT_ACTION
    assert "not supported by this backend: group generic:not-a-group" in output


def test_a_protocol_family_can_be_selected(parser, capsys):
    full = _json(parser, capsys, ["protocols"])["protocols"]
    family = next(iter(full["families"]))
    selected = _json(parser, capsys, ["protocols", "--family", family])["protocols"]
    assert list(selected["families"]) == [family]
    assert selected["missing_families"] == []


def test_an_unknown_protocol_family_is_reported_not_dropped(parser, capsys):
    code, output = _run(parser, capsys, ["protocols", "--family", "No Such Family"])
    assert code == info_cli.EXIT_ACTION
    assert "not supported by this backend: family No Such Family" in output


def test_vendor_protocols_get_their_own_family(parser, capsys):
    section = _json(parser, capsys, ["protocols"])["protocols"]
    assert "Oracle-specific" in section["families"]
    assert section["families"]["Oracle-specific"]


# ---------------------------------------------------------------------------
# partition
# ---------------------------------------------------------------------------
def test_the_partition_section_equals_the_partition_cli_payload(parser, capsys):
    expected = partition_cli._status_payload(OracleDialect(version=info_mod.OFFLINE_VERSION))
    payload = _json(parser, capsys, ["partition"])
    assert payload["partition"] == expected


# ---------------------------------------------------------------------------
# suggestions
# ---------------------------------------------------------------------------
def test_suggestions_are_grouped_by_the_documented_families(parser, capsys):
    payload = _json(parser, capsys, ["suggestions"])["suggestions"]
    assert payload, "Oracle implements suggestion protocols"
    families = payload["families"]
    for category, entries in families.items():
        assert category in info_cli.SUGGESTION_CATEGORY_ORDER
        assert entries
        for entry in entries:
            assert entry["explanation"]
            assert "\n" not in entry["explanation"]

    code, text = _run(parser, capsys, ["suggestions"])
    assert code == info_cli.EXIT_ACTION
    for category in families:
        assert category + " (" in text


# ---------------------------------------------------------------------------
# no hidden connection
# ---------------------------------------------------------------------------
def test_the_report_only_path_never_connects(parser, capsys):
    with patch(
        "rhosocial.activerecord.backend.impl.oracle.backend.OracleBackend.connect",
        side_effect=AssertionError("info must not connect without a named server"),
    ):
        code, _ = _run(parser, capsys, [])
    assert code == info_cli.EXIT_ACTION


def test_a_named_server_goes_through_the_backend(parser, capsys):
    backend = MagicMock()
    backend.dialect = OracleDialect(version=(21, 3, 0))
    backend.config = MagicMock(host="db.local", port=1521, database=None, username="system")
    backend.get_server_version.return_value = (21, 3, 0)
    with patch(
        "rhosocial.activerecord.backend.impl.oracle.backend.OracleBackend",
        return_value=backend,
    ):
        payload = _json(parser, capsys, ["version", "--host", "db.local"])
    assert payload["version"]["source"] == "adapted"
    backend.connect.assert_called_once()
    assert backend.introspect_and_adapt.called
    backend.disconnect.assert_called_once()
