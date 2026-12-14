# src/rhosocial/activerecord/backend/impl/oracle/suggestion/string_concatenation_suggestion.py
"""Oracle's concatenation answer: the ``||`` operator, or the binary ``CONCAT``.

Oracle spells concatenation two ways: the standard ``||`` operator (any number
of operands) and the ``CONCAT`` function, which takes **exactly two**
arguments. ``||`` is therefore the default, and ``CONCAT`` is offered only when
the caller asks for a function *and* the request has two operands; a wider
function request is refused under ``strict`` and downgraded with an
``honoured=False`` report otherwise.
"""

from __future__ import annotations

from typing import Optional

from rhosocial.activerecord.backend.suggestion.definitions.property import (
    suggestion_property_reports,
)
from rhosocial.activerecord.backend.suggestion.definitions.state import (
    SuggestionAnswerStatus,
    SuggestionValueState,
)
from rhosocial.activerecord.backend.suggestion.definitions.string_concatenation import (
    ConcatenationMechanism,
    ConcatenationProperty,
    StringConcatenationRequest,
    StringConcatenationSuggestion,
)

__all__ = [
    "ORACLE_CONCAT_FUNCTION",
    "OracleStringConcatenationSuggestionMixin",
]

#: Oracle's concatenation function; it takes exactly two arguments.
ORACLE_CONCAT_FUNCTION = "CONCAT"

#: One immutable default: the request is frozen, so sharing it as a parameter
#: default is safe and the signature stays free of a call.
_DEFAULT_STRING_CONCATENATION_REQUEST = StringConcatenationRequest()


def _reports(
    request: StringConcatenationRequest,
    honoured: tuple,
    reasons: dict,
) -> tuple:
    """One report per requested property, in request order."""
    return suggestion_property_reports(
        [property_.value for property_ in request.requested],
        [
            item.value if isinstance(item, ConcatenationProperty) else str(item)
            for item in honoured
        ],
        reasons,
    )


class OracleStringConcatenationSuggestionMixin:
    """Answer with ``||`` by default, or the two-operand ``CONCAT``."""

    #: Oracle concatenates with ``||``; the function is a second, narrower form.
    STRING_CONCATENATION: Optional[str] = None

    def suggest_string_concatenation(
        self,
        request: StringConcatenationRequest = _DEFAULT_STRING_CONCATENATION_REQUEST,
    ) -> StringConcatenationSuggestion:
        """Answer with a mechanism and, for a function, its name."""
        preferred = request.preferred
        if preferred is ConcatenationMechanism.FUNCTION and request.operand_count == 2:
            return StringConcatenationSuggestion(
                SuggestionAnswerStatus.SATISFIED,
                SuggestionValueState.VALUED,
                mechanism=ConcatenationMechanism.FUNCTION,
                function=ORACLE_CONCAT_FUNCTION,
                property_reports=_reports(
                    request,
                    (
                        ConcatenationProperty.MECHANISM,
                        ConcatenationProperty.FUNCTION_NAME,
                        ConcatenationProperty.CATALOGUE_MEMBERSHIP,
                        ConcatenationProperty.OPERAND_COUNT,
                    ),
                    {},
                ),
            )
        if preferred is ConcatenationMechanism.FUNCTION:
            reason = (
                "Oracle's CONCAT takes exactly two arguments; the || operator "
                f"joins {request.operand_count} operands"
            )
            reasons = {
                ConcatenationProperty.MECHANISM.value: reason,
                ConcatenationProperty.FUNCTION_NAME.value: reason,
                ConcatenationProperty.OPERAND_COUNT.value: reason,
            }
            if request.strict:
                return StringConcatenationSuggestion(
                    SuggestionAnswerStatus.REFUSED,
                    SuggestionValueState.ABSENT,
                    alternatives=(ConcatenationMechanism.OPERATOR,),
                    reason=reason,
                    property_reports=_reports(
                        request,
                        (ConcatenationProperty.CATALOGUE_MEMBERSHIP,),
                        reasons,
                    ),
                )
            return StringConcatenationSuggestion(
                SuggestionAnswerStatus.SATISFIED,
                SuggestionValueState.ABSENT,
                reason=reason,
                property_reports=_reports(
                    request,
                    (ConcatenationProperty.CATALOGUE_MEMBERSHIP,),
                    reasons,
                ),
            )
        return StringConcatenationSuggestion(
            SuggestionAnswerStatus.SATISFIED,
            SuggestionValueState.VALUED,
            mechanism=ConcatenationMechanism.OPERATOR,
            property_reports=_reports(
                request,
                (
                    ConcatenationProperty.MECHANISM,
                    ConcatenationProperty.FUNCTION_NAME,
                    ConcatenationProperty.OPERAND_COUNT,
                ),
                {
                    ConcatenationProperty.CATALOGUE_MEMBERSHIP.value: (
                        "the || operator uses no function name"
                    ),
                },
            ),
        )
