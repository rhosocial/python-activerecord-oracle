# src/rhosocial/activerecord/backend/impl/oracle/suggestion/specific_data_adapter_suggestion.py
"""Oracle's answer for its own value classes' adapter suggestions."""

from __future__ import annotations

from rhosocial.activerecord.backend.suggestion.definitions.data_adapters import (
    SpecificDataAdapterRequest,
    SpecificDataAdapterSuggestion,
)
from rhosocial.activerecord.backend.suggestion.definitions.state import (
    SuggestionAnswerStatus,
    SuggestionValueState,
)
from rhosocial.activerecord.backend.suggestion.definitions.type_suggestion import (
    type_property_reports,
)

__all__ = ["OracleSpecificDataAdapterSuggestionMixin"]

#: One immutable default: the request is frozen, so sharing it as a parameter
#: default is safe and the signature stays free of a call.
_DEFAULT_SPECIFIC_DATA_ADAPTER_REQUEST = SpecificDataAdapterRequest()


class OracleSpecificDataAdapterSuggestionMixin:
    """No backend-owned extra adapter types."""

    def suggest_specific_data_adapters(
        self,
        request: SpecificDataAdapterRequest = _DEFAULT_SPECIFIC_DATA_ADAPTER_REQUEST,
    ) -> SpecificDataAdapterSuggestion:
        """No backend-owned extra adapter types."""
        return SpecificDataAdapterSuggestion(
            SuggestionAnswerStatus.SATISFIED,
            SuggestionValueState.ABSENT,
            {},
            property_reports=type_property_reports(
                request.requested, request.requested
            ),
        )
