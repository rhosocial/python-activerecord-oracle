# src/rhosocial/activerecord/backend/impl/oracle/suggestion/specific_data_adapter_suggestion.py
"""Oracle's answer for its own value classes' adapter suggestions."""

from __future__ import annotations

from rhosocial.activerecord.backend.suggestion.definitions import (
    SpecificDataAdapterSuggestion,
)

__all__ = ["OracleSpecificDataAdapterSuggestionMixin"]


class OracleSpecificDataAdapterSuggestionMixin:
    """No backend-owned extra adapter types."""

    def suggest_specific_data_adapters(self) -> SpecificDataAdapterSuggestion:
        """No backend-owned extra adapter types."""
        return SpecificDataAdapterSuggestion(table={})
