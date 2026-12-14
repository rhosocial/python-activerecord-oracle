# src/rhosocial/activerecord/backend/impl/oracle/suggestion/function_suggestion.py
"""Oracle's SQL function catalogue suggestion.

The version table itself is data and stays in
``rhosocial.activerecord.backend.impl.oracle.function_versions``; it is read
lazily inside the method so this module does not pull the catalogue in at
import time.
"""

from __future__ import annotations

from rhosocial.activerecord.backend.suggestion.definitions.functions import (
    FunctionEntry,
    FunctionRequest,
    FunctionSuggestion,
    function_answer,
)
from rhosocial.activerecord.backend.suggestion.definitions.state import (
    SuggestionAnswerStatus,
    SuggestionValueState,
)
from rhosocial.activerecord.backend.suggestion.definitions.type_suggestion import (
    type_property_reports,
)

__all__ = ["OracleFunctionSuggestionMixin"]

#: One immutable default: the request is frozen, so sharing it as a parameter
#: default is safe and the signature stays free of a call.
_DEFAULT_FUNCTION_REQUEST = FunctionRequest()


class OracleFunctionSuggestionMixin:
    """Oracle's answer to "which SQL functions does this dialect render"."""

    def suggest_functions(
        self, request: FunctionRequest = _DEFAULT_FUNCTION_REQUEST
    ) -> FunctionSuggestion:
        """Return the SQL function catalogue this dialect renders."""
        from rhosocial.activerecord.backend.impl.oracle.function_versions import (
            ORACLE_FUNCTION_VERSIONS,
        )

        expression_constructors = {
            "xmlagg",
            "xmlattributes",
            "xmlcomment",
            "xmlconcat",
            "xmlelement",
            "xmlexists",
            "xmlforest",
            "xmlparse",
            "xmlpi",
            "xmlquery",
            "xmlroot",
            "xmlserialize",
            "xmltable",
        }
        supported = set()
        # One read of the version for the whole table. A range is not a
        # "reaches this floor" question, so it is answered against
        # ``version_or_none`` directly; an unmeasured version fails both
        # branches, which is the same answer ``version_at_least`` gives.
        known_version = self.version_or_none
        for func_name, (min_ver, max_ver) in ORACLE_FUNCTION_VERSIONS.items():
            if func_name in expression_constructors:
                continue
            if max_ver is None:
                available = self.version_at_least(min_ver)
            else:
                available = known_version is not None and min_ver <= known_version <= max_ver
            if available:
                supported.add(func_name)

        entries = {}
        for name in request.functions:
            if name in supported:
                entries[name] = FunctionEntry(
                    SuggestionAnswerStatus.SATISFIED,
                    SuggestionValueState.VALUED,
                )
            else:
                entries[name] = FunctionEntry(
                    SuggestionAnswerStatus.SATISFIED,
                    SuggestionValueState.ABSENT,
                    reason="not available at this Oracle version",
                )
        reports = type_property_reports(request.requested, request.requested)
        return function_answer(supported, entries, request, reports)
