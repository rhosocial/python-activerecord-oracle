# src/rhosocial/activerecord/backend/impl/oracle/suggestion/alter_sequence_suggestion.py
"""Oracle's per-operation ALTER answers for sequences.

Oracle owns sequences as first-class objects: create and drop are native, and
an in-place alter is answered as a drop plus a create because Oracle's
``ALTER SEQUENCE`` cannot change every property the request may carry.  The
composed chain keeps both statements so a caller can see the two steps.
"""

from __future__ import annotations

from typing import Any

from ....expression.objects import Sequence, Table
from ....expression.statements import CreateSequenceStatement, DropSequenceStatement
from ....suggestion import (
    AlterAlterSequenceRequest,
    AlterAlterSequenceSuggestion,
    AlterCreateSequenceRequest,
    AlterCreateSequenceSuggestion,
    AlterDropSequenceRequest,
    AlterDropSequenceSuggestion,
    AlterStep,
    AlterStepRole,
    AlterTableProperty,
    ChangePointFallback,
)
from ._alter_common import alter_refused, alter_valued

__all__ = [
    "OracleAlterAlterSequenceSuggestionMixin",
    "OracleAlterCreateSequenceSuggestionMixin",
    "OracleAlterDropSequenceSuggestionMixin",
]


def _table_refusal(self, request: Any, value_class: Any) -> Any:
    """The refusal for a request whose table is not an expression reference."""
    if isinstance(request.table, Table):
        return None
    return alter_refused(
        self,
        request,
        value_class,
        "ALTER TABLE needs an expression Table reference",
        fallbacks=(ChangePointFallback.SUPPLY_DECLARATION,),
    )


class OracleAlterCreateSequenceSuggestionMixin:
    """Answer the create-sequence operation with ``CREATE SEQUENCE``."""

    def suggest_alter_create_sequence(
        self, request: AlterCreateSequenceRequest
    ) -> AlterCreateSequenceSuggestion:
        refusal = _table_refusal(self, request, AlterCreateSequenceSuggestion)
        if refusal is not None:
            return refusal
        if not request.name:
            return alter_refused(
                self,
                request,
                AlterCreateSequenceSuggestion,
                "CREATE SEQUENCE needs the sequence name",
                fallbacks=(ChangePointFallback.SUPPLY_FIELD,),
            )
        if not self.supports_create_sequence():
            return alter_refused(
                self,
                request,
                AlterCreateSequenceSuggestion,
                "this Oracle dialect cannot create a sequence",
            )
        step = AlterStep(
            AlterStepRole.SEQUENCE_CREATE,
            CreateSequenceStatement(self, Sequence(self, request.name)),
            target=request.name,
        )
        return alter_valued(
            self,
            request,
            AlterCreateSequenceSuggestion,
            (step,),
            honoured=(AlterTableProperty.SEQUENCES, AlterTableProperty.TRANSACTIONAL),
        )


class OracleAlterDropSequenceSuggestionMixin:
    """Answer the drop-sequence operation with ``DROP SEQUENCE``."""

    def suggest_alter_drop_sequence(
        self, request: AlterDropSequenceRequest
    ) -> AlterDropSequenceSuggestion:
        refusal = _table_refusal(self, request, AlterDropSequenceSuggestion)
        if refusal is not None:
            return refusal
        if not request.name:
            return alter_refused(
                self,
                request,
                AlterDropSequenceSuggestion,
                "DROP SEQUENCE needs the sequence name",
                fallbacks=(ChangePointFallback.SUPPLY_FIELD,),
            )
        if not self.supports_drop_sequence():
            return alter_refused(
                self,
                request,
                AlterDropSequenceSuggestion,
                "this Oracle dialect cannot drop a sequence",
            )
        step = AlterStep(
            AlterStepRole.SEQUENCE_DROP,
            DropSequenceStatement(
                self,
                Sequence(self, request.name),
                if_exists=request.if_exists,
            ),
            target=request.name,
        )
        return alter_valued(
            self,
            request,
            AlterDropSequenceSuggestion,
            (step,),
            honoured=(AlterTableProperty.SEQUENCES, AlterTableProperty.TRANSACTIONAL),
        )


class OracleAlterAlterSequenceSuggestionMixin:
    """Answer the alter-sequence operation as a drop plus a create."""

    def suggest_alter_alter_sequence(
        self, request: AlterAlterSequenceRequest
    ) -> AlterAlterSequenceSuggestion:
        refusal = _table_refusal(self, request, AlterAlterSequenceSuggestion)
        if refusal is not None:
            return refusal
        if not request.name:
            return alter_refused(
                self,
                request,
                AlterAlterSequenceSuggestion,
                "ALTER SEQUENCE needs the sequence name",
                fallbacks=(ChangePointFallback.SUPPLY_FIELD,),
            )
        if not (self.supports_drop_sequence() and self.supports_create_sequence()):
            return alter_refused(
                self,
                request,
                AlterAlterSequenceSuggestion,
                "this Oracle dialect cannot replace a sequence",
            )
        target = request.new_name or request.name
        steps = (
            AlterStep(
                AlterStepRole.SEQUENCE_DROP,
                DropSequenceStatement(self, Sequence(self, request.name)),
                target=request.name,
            ),
            AlterStep(
                AlterStepRole.SEQUENCE_CREATE,
                CreateSequenceStatement(self, Sequence(self, target)),
                target=target,
            ),
        )
        return alter_valued(
            self,
            request,
            AlterAlterSequenceSuggestion,
            steps,
            honoured=(AlterTableProperty.SEQUENCES, AlterTableProperty.TRANSACTIONAL),
        )
