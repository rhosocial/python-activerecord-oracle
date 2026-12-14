# tests/.../test_oracle_data_type_protocol_contract.py
"""This backend's own data-type protocol contract (D9 + substitutes).

Backend functionality is tested here, in this repository: nothing in this file
belongs in the shared testsuite. Core concepts are discovered, not listed, so a
concept added to core later cannot slip past a stale list.
"""

import pytest

from rhosocial.activerecord.backend.expression.types import DataType
from rhosocial.activerecord.backend.impl.oracle.dialect import OracleDialect

#: Versions spanning the gates this backend declares.
VERSIONS = [(18, 4, 0), (23, 26, 1)]


def _dialect(version):
    return OracleDialect(version=version)


def _core_concepts():
    seen = set()
    stack = [DataType]
    while stack:
        klass = stack.pop()
        if klass in seen:
            continue
        seen.add(klass)
        stack.extend(klass.__subclasses__())
    return sorted(
        {
            klass.name
            for klass in seen
            if klass is not DataType
            and klass.__module__.startswith("rhosocial.activerecord.backend.expression.types")
            and klass.name
        }
    )



def _supported_data_types(dialect):
    """Derive the formatter-backed support map (core retired the old support map).

    A formatter is the declaration of support; a ``supports_data_type_<name>``
    probe is the only thing that can opt a rendered name out (version gates).
    """
    import re

    by_name = {}
    stack = [DataType]
    seen = set()
    while stack:
        klass = stack.pop()
        if klass in seen:
            continue
        seen.add(klass)
        name = getattr(klass, "name", None)
        if name:
            by_name.setdefault(name, klass)
        stack.extend(klass.__subclasses__())

    result = {}
    for member in dir(type(dialect)):
        match = re.match(r"^format_data_type_([a-z][a-z0-9_]*)$", member)
        if not match:
            continue
        name = match.group(1)
        probe = getattr(dialect, f"supports_data_type_{name}", None)
        if probe is not None and not probe():
            continue
        klass = by_name.get(name)
        if klass is not None:
            result[name] = klass
    return result

def _renderable_substitute(dialect, klass):
    """Minimum valid construction for substitutes that carry parameters.

    These three cannot be built with no arguments; the values are chosen only
    to exercise rendering, not to stand for any real column.
    """
    if klass.__name__ == "PostgresEnumColumnType":
        return klass(dialect, type_name="status", values=["a", "b"])
    if klass.__name__ == "MySQLVarBinaryType":
        return klass(dialect, length=16)
    if klass.__name__ == "CustomType":
        return klass(dialect, raw="ARRAY")
    return klass(dialect)


@pytest.mark.parametrize("version", VERSIONS)
def test_every_core_concept_is_declared(version):
    """D9: rendered or substituted -- silence is not an answer."""
    dialect = _dialect(version)
    supported = set(_supported_data_types(dialect))
    substitutes = {key: entry.value for key, entry in dialect.suggest_substitute_types().mapping.items()}
    undeclared = [
        name for name in _core_concepts() if name not in supported and name not in substitutes
    ]
    assert not undeclared, f"{version}: {undeclared} are neither rendered nor substituted"


@pytest.mark.parametrize("version", VERSIONS)
def test_substitutes_are_disjoint_and_renderable(version):
    """A substitute must be a DataType class this dialect really writes."""
    dialect = _dialect(version)
    supported = set(_supported_data_types(dialect))
    substitutes = {key: entry.value for key, entry in dialect.suggest_substitute_types().mapping.items()}
    assert not supported & set(substitutes)

    for key, klass in substitutes.items():
        assert isinstance(klass, type) and issubclass(klass, DataType), key
        sql, _ = dialect.format_data_type(_renderable_substitute(dialect, klass))
        assert sql, f"{version}: {key} -> {klass.__name__} renders nothing"


@pytest.mark.parametrize("version", VERSIONS)
def test_formatter_and_probe_families_are_one_to_one(version):
    """D10: a formatter has a probe, and an absent answer is an explicit probe.

    the formatter family may omit a version-gated concept; that is an
    answer only when its probe says False. A formatter with no probe at all,
    or a supported key with no formatter, breaks the 1:1 discipline.
    """
    dialect = _dialect(version)
    format_names = {
        member[len("format_data_type_") :]
        for member in dir(dialect)
        if member.startswith("format_data_type_")
    }
    probe_names = {
        member[len("supports_data_type_") :]
        for member in dir(dialect)
        if member.startswith("supports_data_type_")
    }
    assert format_names, "the dialect must implement a format_data_type_* family"
    assert format_names == probe_names, (
        f"format-only: {sorted(format_names - probe_names)}, "
        f"probe-only: {sorted(probe_names - format_names)}"
    )

    supported = set(_supported_data_types(dialect))
    assert supported <= format_names
    for name in sorted(format_names - supported):
        probe = getattr(dialect, f"supports_data_type_{name}")
        assert probe() is False, f"{name} has a formatter but no False probe explains its absence"
