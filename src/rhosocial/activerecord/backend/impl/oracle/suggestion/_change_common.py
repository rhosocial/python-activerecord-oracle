# src/rhosocial/activerecord/backend/impl/oracle/suggestion/_change_common.py
"""Shared readers for the four migration change-point suggestions.

Core freezes a change point's declaration projections with ``_freeze``
(``migration/schema_change.py``): an expression becomes
``("params", ((name, value), ...))`` and everything else is either a primitive
or a ``("repr", text)`` fallback. These readers decode that shape so a
suggestion can decide, from the point alone, whether a real node can be built.
The projections deliberately carry no expression class, so a frozen-only point
cannot reconstruct a concrete branch/type (e.g. an ADD CONSTRAINT) and must be
declined rather than guessed. The enriched points instead carry the model's live
declaration alongside the projection; when a suggestion needs the branch class
it reads that field and still declines a point that does not provide one.
"""

from __future__ import annotations

import dataclasses
from typing import Any, Dict, Iterable, Mapping, Optional

from rhosocial.activerecord.backend.suggestion import suggestion_property_reports

__all__ = ["answer", "refuse", "projection_name", "projection_params"]


def projection_params(value: Any) -> Optional[Dict[str, Any]]:
    """Decode a ``_freeze`` ``("params", ((k, v), ...))`` projection.

    Returns ``None`` for any other shape -- a primitive, a ``("repr", ...)``
    fallback, or a malformed value -- which is how a suggestion tells that the
    point did not carry a reconstructable declaration.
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


def _reports(
    requested: Iterable[str],
    honoured: Optional[Iterable[str]],
    reasons: Optional[Mapping[str, str]],
) -> Any:
    """Build property reports, treating an omitted honoured set as "all"."""
    names = tuple(requested)
    return suggestion_property_reports(
        names,
        names if honoured is None else honoured,
        reasons,
    )


def answer(
    point: Any,
    operations: Any,
    *,
    requested: Iterable[str] = (),
    honoured: Optional[Iterable[str]] = None,
    reasons: Optional[Mapping[str, str]] = None,
) -> Any:
    """Return ``point`` with ``operations`` and its property reports filled.

    The four change-point values are frozen dataclasses, so a new instance is
    returned; a bare label (the legacy shape) has no ``operations`` slot and is
    passed through unchanged. Every requested property is reported as honoured
    unless a caller names the ones it did not use.
    """
    if dataclasses.is_dataclass(point):
        return dataclasses.replace(
            point,
            operations=operations,
            property_reports=_reports(requested, honoured, reasons),
        )
    return point


def refuse(
    point: Any,
    reason: str,
    *,
    alternatives: Iterable[str],
    requested: Iterable[str],
    honoured: Optional[Iterable[str]] = None,
    reasons: Optional[Mapping[str, str]] = None,
) -> Any:
    """Return ``point`` with an explicit refusal and its explanation.

    A refusal keeps the tri-state ``False`` while carrying the reason, the real
    alternatives and one report per requested property, so a caller can tell a
    genuine "no mechanism" from a silently skipped point.
    """
    if dataclasses.is_dataclass(point):
        return dataclasses.replace(
            point,
            operations=False,
            alternatives=tuple(alternatives),
            reason=reason,
            property_reports=_reports(requested, honoured, reasons),
        )
    return point
