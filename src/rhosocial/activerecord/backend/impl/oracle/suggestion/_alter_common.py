# src/rhosocial/activerecord/backend/impl/oracle/suggestion/_alter_common.py
"""Shared constructors for Oracle's per-operation ALTER TABLE suggestions.

Every per-operation ALTER request carries one change and one report list; the
mixin methods differ in the expression they create, not in how they package the
answer.  These helpers keep the status/state vocabulary, the failure policy and
the property reports in one place, so an operation module only decides which
statement -- or refusal -- Oracle can offer.
"""

from __future__ import annotations

from typing import Any, Iterable, Mapping, Optional, Protocol, Tuple, runtime_checkable

from ....suggestion import (
    ChangePointFallback,
    SuggestionAnswerStatus,
    SuggestionValueState,
    chain_advisories,
    dialect_transactional_ddl,
    failure_policy,
    suggestion_property_reports,
)

__all__ = [
    "alter_absent",
    "alter_refused",
    "alter_reports",
    "alter_valued",
    "column_default",
    "column_not_null",
    "BranchCarrier",
    "ConstraintsHolder",
    "Valued",
]


@runtime_checkable
class ConstraintsHolder(Protocol):
    """A declaration that lists its column constraints."""

    constraints: Any


@runtime_checkable
class BranchCarrier(Protocol):
    """A constraint wrapper that carries the concrete branch."""

    branch: Any


@runtime_checkable
class Valued(Protocol):
    """A value that carries its payload as ``value``."""

    value: Any


def column_not_null(declaration: Any) -> bool:
    """Whether a column declaration carries a NOT NULL constraint."""
    from ....expression.statements import ColumnNotNullConstraint

    constraints = declaration.constraints if isinstance(declaration, ConstraintsHolder) else ()
    for constraint in constraints or ():
        branch = constraint.branch if isinstance(constraint, BranchCarrier) else constraint
        if isinstance(branch, ColumnNotNullConstraint):
            return True
    return False


def column_default(declaration: Any) -> Tuple[bool, Any]:
    """The column declaration's default: whether one exists and its value."""
    from ....expression.statements import ColumnDefaultConstraint

    constraints = declaration.constraints if isinstance(declaration, ConstraintsHolder) else ()
    for constraint in constraints or ():
        branch = constraint.branch if isinstance(constraint, BranchCarrier) else constraint
        if isinstance(branch, ColumnDefaultConstraint):
            return True, branch.value
    return False, None


def _names(request: Any) -> Tuple[str, ...]:
    """The request's report names, normalised to their words."""
    return tuple(str(item) for item in request.requested)


def alter_reports(
    request: Any,
    honoured: Iterable[Any] = (),
    reasons: Optional[Mapping[Any, str]] = None,
) -> Tuple[Any, ...]:
    """One property report per requested property, in request order."""
    honoured_names = tuple(str(item) for item in honoured)
    reason_map = {str(key): value for key, value in (reasons or {}).items()}
    return suggestion_property_reports(_names(request), honoured_names, reason_map)


def _policy(dialect: Any, step_count: int) -> Tuple[Any, Tuple[Any, ...]]:
    """The failure policy and advisories a chain of this length can promise."""
    transactional = dialect_transactional_ddl(dialect)
    return (
        failure_policy(transactional, step_count),
        chain_advisories(transactional, step_count),
    )


def alter_valued(
    dialect: Any,
    request: Any,
    value_class: Any,
    steps: Iterable[Any],
    *,
    honoured: Optional[Iterable[Any]] = None,
    reasons: Optional[Mapping[Any, str]] = None,
    requires_data: bool = False,
) -> Any:
    """Create one operation's satisfied, valued answer."""
    steps = tuple(steps)
    policy, advisories = _policy(dialect, len(steps) or 1)
    return value_class(
        status=SuggestionAnswerStatus.SATISFIED,
        state=SuggestionValueState.VALUED,
        steps=steps,
        property_reports=alter_reports(
            request,
            _names(request) if honoured is None else honoured,
            reasons,
        ),
        failure_policy=policy,
        advisories=advisories,
        requires_data=requires_data,
    )


def alter_refused(
    dialect: Any,
    request: Any,
    value_class: Any,
    reason: str,
    *,
    alternatives: Iterable[Any] = (),
    fallbacks: Iterable[Any] = (ChangePointFallback.MIGRATION,),
) -> Any:
    """Create one operation's refusal: absent, with a typed route and a reason."""
    policy, advisories = _policy(dialect, 1)
    return value_class(
        status=SuggestionAnswerStatus.REFUSED,
        state=SuggestionValueState.ABSENT,
        alternatives=tuple(alternatives),
        fallbacks=tuple(fallbacks),
        reason=reason,
        property_reports=alter_reports(
            request,
            (),
            {name: reason for name in request.requested},
        ),
        failure_policy=policy,
        advisories=advisories,
    )


def alter_absent(
    dialect: Any,
    request: Any,
    value_class: Any,
    reason: str = "",
    *,
    honoured: Optional[Iterable[Any]] = None,
    reasons: Optional[Mapping[Any, str]] = None,
) -> Any:
    """Create one operation's satisfied answer for which no statement is needed."""
    policy, advisories = _policy(dialect, 1)
    return value_class(
        status=SuggestionAnswerStatus.SATISFIED,
        state=SuggestionValueState.ABSENT,
        reason=reason,
        property_reports=alter_reports(
            request,
            () if honoured is None else honoured,
            reasons,
        ),
        failure_policy=policy,
        advisories=advisories,
    )
