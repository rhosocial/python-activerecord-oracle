# src/rhosocial/activerecord/backend/impl/oracle/suggestion/data_type_suggestion.py
"""Oracle's suggested data types: what a bare field is declared as here.

The table itself is data and stays in the compatibility module
``.data_type_suggestions``; it is read lazily inside the method so this module
never imports that module at import time (the compatibility module re-exports
this class, and a module-level import would close the cycle).

See that module's docstring for the server facts behind every entry.
"""

from __future__ import annotations

from rhosocial.activerecord.backend.suggestion.definitions.data_types import (
    DataTypeEntry,
    DataTypeRequest,
    DataTypeSuggestion,
    data_type_answer,
)
from rhosocial.activerecord.backend.suggestion.definitions.type_suggestion import (
    type_property_reports,
)

__all__ = ["OracleDataTypeSuggestionMixin"]

#: One immutable default: the request is frozen, so sharing it as a parameter
#: default is safe and the signature stays free of a call.
_DEFAULT_DATA_TYPE_REQUEST = DataTypeRequest()


class OracleDataTypeSuggestionMixin:
    """Oracle's answer to "what declaration does a bare field get here"."""

    def suggest_data_types(
        self, request: DataTypeRequest = _DEFAULT_DATA_TYPE_REQUEST
    ) -> DataTypeSuggestion:
        """The declaration suggested for each framework-modelled type.

        Returns:
            A fresh table, so a caller mutating the answer cannot reach the
            table every later resolution reads.
        """
        from .data_type_suggestions import ORACLE_DATA_TYPE_SUGGESTIONS

        entries = {
            python_type: DataTypeEntry.valued(data_type)
            for python_type, data_type in ORACLE_DATA_TYPE_SUGGESTIONS.items()
            if data_type is not None
        }
        reports = type_property_reports(request.requested, request.requested)
        return data_type_answer(entries, request, DataTypeSuggestion, reports)
