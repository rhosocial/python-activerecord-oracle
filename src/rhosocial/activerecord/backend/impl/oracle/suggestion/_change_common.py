# src/rhosocial/activerecord/backend/impl/oracle/suggestion/_change_common.py
"""Shared readers for the four migration change-point suggestions.

Core freezes a change point's declaration projections with ``_freeze``
(``migration/schema_change.py``): an expression becomes
``("params", ((name, value), ...))`` and everything else is either a primitive
or a ``("repr", text)`` fallback. These readers decode that shape so a
suggestion can decide, from the request alone, whether a real node can be
created. The projections deliberately carry no expression class, so a frozen-only
point cannot reconstruct a concrete branch/type (e.g. an ADD CONSTRAINT) and
must be declined rather than guessed. The enriched points instead carry the
model's live declaration alongside the projection; when a suggestion needs the
branch class it reads that field and still declines a point that does not
provide one.
"""

from __future__ import annotations

from typing import Any, Dict, Iterable, Mapping, Optional

from rhosocial.activerecord.backend.suggestion.definitions.change_plan import (
    ChangePointFallback,
    ChangePointProperty,
    change_point_reports,
)
from rhosocial.activerecord.backend.suggestion.definitions.state import (
    SuggestionAnswerStatus,
    SuggestionValueState,
)

__all__ = [
    "answer",
    "projection_name",
    "projection_params",
    "refuse",
]


def projection_params(value: Any) -> Optional[Dict[str, Any]]:
    """Decode a ``_freeze`` ``("params", ((k, v), ...))`` projection.

    Returns ``None`` for any other shape -- a primitive, a ``("repr", ...)``
    fallback, or a malformed value -- which is how a suggestion tells that the
    request did not carry a reconstructable declaration.
    """
    if (
        isinstance(value, tuple)
        and len(value) == 2
        and value[0] == "params"
        and isinstance(value[1], tuple)
        and all(isinstance(item, tuple) and len(item) == 2 for item in value[1])
    ):
        return {key: item_value for key, item_value in value[1]}
    return None


def projection_name(params: Optional[Dict[str, Any]]) -> Optional[str]:
    """Return a non-empty declaration name from a decoded projection."""
    if not params:
        return None
    name = params.get("name")
    if isinstance(name, str) and name.strip():
        return name
    return None


def _name(item: Any) -> str:
    """The report name of a property, enum or plain string."""
    if isinstance(item, ChangePointProperty):
        return item.value
    return str(item)


def _reports(
    request: Any,
    honoured: Optional[Iterable[Any]],
    reasons: Optional[Mapping[Any, str]],
) -> Any:
    """Create property reports, treating an omitted honoured set as "all".

    A requested property the answer did not honour without an explicit reason
    would leave a report with an empty explanation; the shared contract asks
    every unhonoured report to say why, so a generic reason is filled in.
    """
    honoured_items = tuple(request.requested if honoured is None else honoured)
    honoured_names = {_name(item) for item in honoured_items}
    reason_map = {_name(key): text for key, text in (reasons or {}).items()}
    for item in request.requested:
        name = _name(item)
        if name not in honoured_names and not reason_map.get(name):
            reason_map[name] = "this fact did not contribute to the answer"
    return change_point_reports(request.requested, honoured_items, reason_map)


def answer(
    request: Any,
    operations: Any,
    answer_cls: type,
    *,
    honoured: Optional[Iterable[Any]] = None,
    reasons: Optional[Mapping[Any, str]] = None,
) -> Any:
    """Create a satisfied answer carrying ``operations`` (possibly none)."""
    chain = tuple(operations or ())
    return answer_cls(
        SuggestionAnswerStatus.SATISFIED,
        SuggestionValueState.VALUED if chain else SuggestionValueState.ABSENT,
        operations=chain,
        property_reports=_reports(request, honoured, reasons),
    )


def refuse(
    request: Any,
    reason: str,
    *,
    alternatives: Iterable[ChangePointFallback],
    answer_cls: type,
    honoured: Optional[Iterable[Any]] = None,
    reasons: Optional[Mapping[Any, str]] = None,
) -> Any:
    """Create an explicit refusal with its alternatives and explanation.

    A refusal honours nothing by default: every requested fact gets an
    unhonoured report, with the generic reason when the caller names none.
    """
    return answer_cls(
        SuggestionAnswerStatus.REFUSED,
        SuggestionValueState.ABSENT,
        alternatives=tuple(alternatives),
        reason=reason,
        property_reports=_reports(
            request, () if honoured is None else honoured, reasons
        ),
    )
