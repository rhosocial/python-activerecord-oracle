# src/rhosocial/activerecord/backend/impl/oracle/suggestion/create_table_layout_suggestion.py
"""Oracle's answer to the create-table layout suggestion protocol.

One decision point: *can this dialect put indexes and comments inline in one
CREATE TABLE statement, or must they be separate statements?* The answer is
assembled from the dialect's own capability probes, so it cannot drift from
what the formatter actually emits.
"""

from __future__ import annotations

from rhosocial.activerecord.backend.suggestion.definitions.create_table_layout import (
    CreateTableLayoutProperty,
    CreateTableLayoutRequest,
    CreateTableLayoutStrategy,
    CreateTableLayoutSuggestion,
)
from rhosocial.activerecord.backend.suggestion.definitions.property import (
    suggestion_property_reports,
)
from rhosocial.activerecord.backend.suggestion.definitions.state import (
    SuggestionAnswerStatus,
    SuggestionValueState,
)

__all__ = ["OracleCreateTableLayoutSuggestionMixin"]

#: One immutable default: the request is frozen, so sharing it as a parameter
#: default is safe and the signature stays free of a call.
_DEFAULT_CREATE_TABLE_LAYOUT_REQUEST = CreateTableLayoutRequest()


class OracleCreateTableLayoutSuggestionMixin:
    """Report how Oracle lays out CREATE TABLE statements.

    Oracle defines indexes in separate ``CREATE INDEX`` statements and has no
    inline table comment, so the layout is ``split``. The individual flags are
    read from the dialect's capability probes rather than hard-coded, so they
    stay in sync with the formatting gates.
    """

    def suggest_create_table_layout(
        self,
        request: CreateTableLayoutRequest = _DEFAULT_CREATE_TABLE_LAYOUT_REQUEST,
    ) -> CreateTableLayoutSuggestion:
        """Answer with the layout this dialect can format."""
        inline_index = self.supports_inline_index()
        inline_comment = self.supports_table_comment()
        single = inline_index and inline_comment
        honoured = []
        reasons = {}
        if not request.has_indexes or inline_index:
            honoured.append(CreateTableLayoutProperty.INLINE_INDEX.value)
        else:
            reasons[CreateTableLayoutProperty.INLINE_INDEX.value] = (
                "Oracle cannot inline indexes into CREATE TABLE"
            )
        if not request.has_comments or inline_comment:
            honoured.append(CreateTableLayoutProperty.INLINE_COMMENT.value)
        else:
            reasons[CreateTableLayoutProperty.INLINE_COMMENT.value] = (
                "Oracle cannot inline comments into CREATE TABLE"
            )
        return CreateTableLayoutSuggestion(
            status=SuggestionAnswerStatus.SATISFIED,
            state=SuggestionValueState.VALUED,
            strategy=(
                CreateTableLayoutStrategy.SINGLE
                if single
                else CreateTableLayoutStrategy.SPLIT
            ),
            inline_index=inline_index,
            inline_comment=inline_comment,
            property_reports=suggestion_property_reports(
                [property_.value for property_ in request.requested],
                honoured,
                reasons,
            ),
        )
