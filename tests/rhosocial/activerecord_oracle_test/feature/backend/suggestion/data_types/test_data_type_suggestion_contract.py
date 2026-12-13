# tests/rhosocial/activerecord_oracle_test/feature/backend/suggestion/data_types/test_data_type_suggestion_contract.py
"""Thin bridge that runs the shared suggested-data-type contract here."""

from rhosocial.activerecord.backend.suggestion import (
    ColumnTypeSuggestion,
    DataAdapterSuggestion,
    DataTypeSuggestion,
    SpecificColumnTypeSuggestion,
    SpecificDataAdapterSuggestion,
    SpecificDataTypeSuggestion,
    SubstituteTypeSuggestion,
)
from rhosocial.activerecord.testsuite.feature.backend.suggestion.data_types.test_data_type_suggestion_contract import *  # noqa: F403

from rhosocial.activerecord.backend.impl.oracle.dialect import OracleDialect


def _published_answers(dialect):
    return (
        dialect.suggest_column_types(),
        dialect.suggest_data_types(),
        dialect.suggest_specific_column_types(),
        dialect.suggest_specific_data_types(),
        dialect.suggest_substitute_types(),
    )


def test_a_published_table_reports_listed_and_unlisted():
    """A normal table lists its members and reports an absent one as unlisted."""
    dialect = OracleDialect(version=(23, 1, 0))
    for suggestion in _published_answers(dialect):
        assert suggestion.published is True
        members = (
            suggestion.mapping
            if isinstance(suggestion, SubstituteTypeSuggestion)
            else suggestion.table
        )
        member = next(iter(members))
        assert suggestion.verdict(member) == "listed"
        assert suggestion.verdict(object()) == "unlisted"


def test_an_unpublished_table_is_never_read_as_missing():
    """``published=False`` is a third verdict, not the same as an absent member."""
    for suggestion in (
        ColumnTypeSuggestion({}, published=False),
        DataTypeSuggestion({}, published=False),
        DataAdapterSuggestion({}, published=False),
        SpecificColumnTypeSuggestion({}, published=False),
        SpecificDataTypeSuggestion({}, published=False),
        SpecificDataAdapterSuggestion({}, published=False),
        SubstituteTypeSuggestion({}, published=False),
    ):
        assert suggestion.verdict(object()) == "unpublished"
