# tests/rhosocial/activerecord_oracle_test/feature/rules/backend/conftest.py
from __future__ import annotations

import importlib

import pytest

from rhosocial.activerecord.testsuite.feature.rules.backend.support import impl_root_of
from rhosocial.activerecord.testsuite.feature.rules.contracts.subject import (
    ExpressionSubject,
    Root,
)
from rhosocial.activerecord.testsuite.feature.rules.contracts.suggestion import (
    SuggestionSubject,
)

IMPL = "rhosocial.activerecord.backend.impl.oracle"
PREFIX = "Oracle"


@pytest.fixture
def subject() -> ExpressionSubject:
    """oracle's namespace, described without spelling its root."""
    expression = importlib.import_module(f"{IMPL}.expression")
    root = impl_root_of(expression)
    return ExpressionSubject(
        label="oracle",
        roots=(Root("oracle", root, IMPL),),
        prefix=PREFIX,
        open_package_root=root,
        impl_module_prefix=IMPL,
    )


@pytest.fixture
def registry() -> object:
    """Oracle's published expression table: core's kinds plus its own."""
    module = importlib.import_module(f"{IMPL}.expression_registry")
    return module.ORACLE_EXPRESSION_REGISTRY


SUGGESTION_BASELINE = {
    "SUG-01": frozenset(
        {
            "create_table_layout_suggestion.py::state=actions",
            "function_suggestion.py::state=actions",
        }
    ),
    "SUG-08": frozenset(
        {
            "suggestion/column_type_suggestion.py::suggest_column_type->None",
        }
    ),
}


@pytest.fixture
def suggestion_subject() -> SuggestionSubject:
    """This backend's suggestion tree, described by its own package."""
    suggestion = importlib.import_module(f"{IMPL}.suggestion")
    backend = impl_root_of(suggestion)
    label = IMPL.rsplit(".", 1)[-1]
    return SuggestionSubject(label=label, roots=(Root(label, backend, IMPL),))


@pytest.fixture
def suggestion_baseline():
    """This backend's pinned suggestion-shape violations."""
    return SUGGESTION_BASELINE
