# src/rhosocial/activerecord/backend/impl/oracle/suggestion/extra_data_adapter_suggestion.py
"""Oracle's answer for its own value classes' adapter suggestions."""

from __future__ import annotations

from rhosocial.activerecord.backend.suggestion.definitions import (
    ExtraDataAdapterSuggestion,
)

__all__ = ["OracleExtraDataAdapterSuggestionMixin"]


class OracleExtraDataAdapterSuggestionMixin:
    """No backend-owned extra adapter types."""

    def suggest_extra_data_adapters(self) -> ExtraDataAdapterSuggestion:
        """No backend-owned extra adapter types."""
        return ExtraDataAdapterSuggestion(table={})
