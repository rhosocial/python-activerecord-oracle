# src/rhosocial/activerecord/backend/impl/oracle/suggestion/index_suggestion.py
"""Oracle's index-type catalogue: the access methods it offers.

Oracle indexes are B-tree by default; bitmap indexes, function-based indexes
and domain indexes are the other shapes the engine knows. The names are
engine-open vocabulary, so they stay strings -- normalised, deduplicated and
never empty by the shared value class.
"""

from __future__ import annotations

from rhosocial.activerecord.backend.suggestion.definitions.index_type import (
    IndexTypeRequest,
    IndexTypeSuggestion,
)
from rhosocial.activerecord.backend.suggestion.definitions.property import (
    suggestion_property_reports,
)
from rhosocial.activerecord.backend.suggestion.definitions.state import (
    SuggestionAnswerStatus,
    SuggestionValueState,
)

__all__ = ["ORACLE_INDEX_TYPES", "OracleIndexSuggestionMixin"]

#: The index access methods this dialect declares.
ORACLE_INDEX_TYPES = ("BTREE", "BITMAP", "FUNCTION-BASED")

#: One immutable default: the request is frozen, so sharing it as a parameter
#: default is safe and the signature stays free of a call.
_DEFAULT_INDEX_TYPE_REQUEST = IndexTypeRequest()


class OracleIndexSuggestionMixin:
    """Answer which index types this backend offers."""

    def suggest_index_types(
        self, request: IndexTypeRequest = _DEFAULT_INDEX_TYPE_REQUEST
    ) -> IndexTypeSuggestion:
        """Answer the catalogue, the chosen access method, or a refusal."""
        types = ORACLE_INDEX_TYPES
        if request.preferred is None:
            return IndexTypeSuggestion(
                SuggestionAnswerStatus.SATISFIED,
                SuggestionValueState.ABSENT,
                types,
                property_reports=suggestion_property_reports(
                    [property_.value for property_ in request.requested],
                    ["types", "using_clause"],
                ),
            )
        preferred = request.preferred.strip().upper()
        if preferred in types:
            return IndexTypeSuggestion(
                SuggestionAnswerStatus.SATISFIED,
                SuggestionValueState.VALUED,
                types,
                type=preferred,
                property_reports=suggestion_property_reports(
                    [property_.value for property_ in request.requested],
                    ["types", "using_clause"],
                ),
            )
        reason = f"Oracle has no {preferred} index type"
        reports = suggestion_property_reports(
            [property_.value for property_ in request.requested],
            [],
            {
                "types": reason,
                "using_clause": "no USING clause is rendered for an unnamed type",
            },
        )
        if request.strict:
            return IndexTypeSuggestion(
                SuggestionAnswerStatus.REFUSED,
                SuggestionValueState.ABSENT,
                types,
                alternatives=types,
                reason=reason,
                property_reports=reports,
            )
        return IndexTypeSuggestion(
            SuggestionAnswerStatus.SATISFIED,
            SuggestionValueState.ABSENT,
            types,
            reason=f"{preferred} is unavailable; the dialect keeps its default",
            property_reports=reports,
        )
