# tests/rhosocial/activerecord_oracle_test/feature/backend/construct/dialect/test_suggestion_families.py
"""Offline contracts for Oracle's suggestion families.

No server is needed: every assertion builds a dialect with a declared version
and reads the suggestion values it returns. The shared testsuite contracts run
these families against an adapted dialect in CI; this module pins the
Oracle-specific decisions that do not need a connection.
"""

import dataclasses

import pytest
from rhosocial.activerecord.backend.expression.types import IntegerType
from rhosocial.activerecord.backend.suggestion import (
    BatchLimitsRequest,
    BatchOperationKind,
    ConcatenationMechanism,
    ConcatenationProperty,
    CreateTableLayoutRequest,
    DataTypeRequest,
    GeneratedKeyPreference,
    GeneratedKeyProperty,
    GeneratedKeyRequest,
    IndexTypeRequest,
    IsolationLevelsRequest,
    StorageEngineRequest,
    StringConcatenationRequest,
    TextEncodingRequest,
    resolve_create_table_layout_suggestion,
    resolve_index_types,
    resolve_isolation_levels,
    resolve_storage_engine_suggestion,
    resolve_string_concatenation,
    resolve_text_encoding_suggestion,
)

from rhosocial.activerecord.backend.impl.oracle.dialect import OracleDialect

ORACLE_23AI = (23, 1, 0)
ORACLE_11G = (11, 2, 0)


@pytest.fixture
def dialect():
    return OracleDialect(version=ORACLE_23AI)


# --- string concatenation -------------------------------------------------


def test_oracle_concatenates_with_the_operator_by_default(dialect):
    answer = dialect.suggest_string_concatenation(StringConcatenationRequest())
    assert answer.mechanism is ConcatenationMechanism.OPERATOR
    assert answer.function is None


def test_oracle_offers_binary_concat_when_asked_for_two_operands(dialect):
    answer = dialect.suggest_string_concatenation(
        StringConcatenationRequest(preferred=ConcatenationMechanism.FUNCTION)
    )
    assert answer.mechanism is ConcatenationMechanism.FUNCTION
    assert answer.function == "CONCAT"
    assert answer.function.lower() in {
        name.lower() for name in dialect.suggest_functions().functions
    }


def test_oracle_refuses_concat_beyond_two_operands_strictly(dialect):
    answer = dialect.suggest_string_concatenation(
        StringConcatenationRequest(
            operand_count=3,
            preferred=ConcatenationMechanism.FUNCTION,
            strict=True,
        )
    )
    assert answer.status.value == "refused"
    assert answer.alternatives == (ConcatenationMechanism.OPERATOR,)
    assert answer.reason


def test_a_lenient_wide_concat_request_is_downgraded_with_a_report(dialect):
    answer = dialect.suggest_string_concatenation(
        StringConcatenationRequest(
            operand_count=3,
            preferred=ConcatenationMechanism.FUNCTION,
            requested=(ConcatenationProperty.MECHANISM,),
        )
    )
    assert answer.status.value == "satisfied"
    assert answer.mechanism is None
    report = {item.name: item for item in answer.property_reports}["mechanism"]
    assert report.honoured is False and report.reason


def test_the_concatenation_resolution_is_structural(dialect):
    resolution = resolve_string_concatenation(dialect, StringConcatenationRequest())
    assert resolution.implemented is True
    assert isinstance(resolution.answer, type(dialect.suggest_string_concatenation()))


# --- index type -----------------------------------------------------------


def test_oracle_publishes_its_index_types(dialect):
    answer = dialect.suggest_index_types()
    assert "BTREE" in answer.types and "BITMAP" in answer.types
    assert answer.listed("btree")  # case-insensitive


def test_an_available_index_type_preference_is_honoured(dialect):
    answer = dialect.suggest_index_types(IndexTypeRequest(preferred="bitmap"))
    assert answer.type == "BITMAP"


def test_an_unavailable_index_type_is_refused_strictly(dialect):
    answer = dialect.suggest_index_types(IndexTypeRequest(preferred="HASH", strict=True))
    assert answer.status.value == "refused"
    assert answer.alternatives == answer.types
    assert answer.reason


def test_the_index_type_resolution_is_implemented(dialect):
    resolution = resolve_index_types(dialect, IndexTypeRequest())
    assert resolution.implemented is True


# --- create-table layout and table options --------------------------------


def test_the_layout_agrees_with_the_capability_probes(dialect):
    layout = dialect.suggest_create_table_layout(CreateTableLayoutRequest())
    assert layout.inline_index == dialect.supports_inline_index()
    assert layout.inline_comment == dialect.supports_table_comment()
    assert layout.status.value == "satisfied"


def test_the_layout_resolution_is_implemented(dialect):
    resolution = resolve_create_table_layout_suggestion(
        dialect, CreateTableLayoutRequest()
    )
    assert resolution.implemented is True


def test_storage_engine_and_text_encoding_are_structural_skips(dialect):
    for resolution in (
        resolve_storage_engine_suggestion(dialect, StorageEngineRequest()),
        resolve_text_encoding_suggestion(dialect, TextEncodingRequest()),
    ):
        assert resolution.implemented is False
        assert resolution.answer is None


# --- isolation levels -----------------------------------------------------


def test_oracle_publishes_read_committed_and_serializable(dialect):
    answer = dialect.suggest_isolation_levels(IsolationLevelsRequest())
    names = {level.name for level in answer.levels}
    assert names == {"READ_COMMITTED", "SERIALIZABLE"}
    assert answer.status.value == "satisfied"


def test_the_isolation_resolution_is_implemented(dialect):
    resolution = resolve_isolation_levels(dialect, IsolationLevelsRequest())
    assert resolution.implemented is True


# --- data types -----------------------------------------------------------


def test_a_data_type_request_narrows_to_one_key(dialect):
    answer = dialect.suggest_data_types(DataTypeRequest(python_type=int))
    assert set(answer.table) == {int}
    assert answer.table[int].value is not None


def test_generated_keys_report_the_property_they_were_asked_for(dialect):
    request = GeneratedKeyRequest(
        default_type=IntegerType(),
        requested=(GeneratedKeyProperty.PREFERENCE, GeneratedKeyProperty.SEQUENCE),
    )
    answer = dialect.suggest_generated_key(request)
    assert {report.name for report in answer.property_reports} == {
        "preference",
        "sequence",
    }
    assert dataclasses.is_dataclass(answer)


def test_a_generated_key_preference_is_honoured_or_refused(dialect):
    request = GeneratedKeyRequest(
        default_type=IntegerType(), preference=GeneratedKeyPreference.SEQUENCE
    )
    answer = dialect.suggest_generated_key(request)
    assert answer.mechanism.value == "sequence"
    assert answer.sequence is not None
    refused = dialect.suggest_generated_key(
        GeneratedKeyRequest(
            default_type=IntegerType(), preference=GeneratedKeyPreference.SERIAL
        )
    )
    assert refused.status.value == "refused"
    assert refused.alternatives


def test_11g_falls_back_to_a_sequence_plan_for_any():
    answer = OracleDialect(version=ORACLE_11G).suggest_generated_key(
        GeneratedKeyRequest(default_type=IntegerType())
    )
    assert answer.mechanism.value == "sequence"
    assert answer.sequence is not None


def test_the_sequence_plan_consumes_namespace_and_owner(dialect):
    answer = dialect.suggest_generated_key(
        GeneratedKeyRequest(
            default_type=IntegerType(),
            preference=GeneratedKeyPreference.SEQUENCE,
            namespace="APP",
            owner="EVENTS.ID",
        )
    )
    assert answer.sequence.schema == "APP"
    assert answer.sequence.owned_by == "EVENTS.ID"


# --- batch limits ---------------------------------------------------------


def test_oracle_declares_the_in_list_ceiling(dialect):
    answer = dialect.suggest_batch_limits()
    assert answer.max_parameters == 1000
    assert answer.rows_per_batch(1) == 1000
    assert answer.rows_per_batch(3) == 333


def test_a_too_wide_batch_is_refused_with_alternatives(dialect):
    answer = dialect.suggest_batch_limits(
        BatchLimitsRequest(
            operation=BatchOperationKind.DELETE,
            parameters_per_row=2,
            row_count=600,
        )
    )
    assert answer.status.value == "refused"
    assert [item.value for item in answer.alternatives] == [
        "smaller_batch",
        "literal_in_list",
    ]
