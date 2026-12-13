# src/rhosocial/activerecord/backend/impl/oracle/suggestion/_common.py
"""Shared helpers and the common base for Oracle's partition suggestion mixins.

Every per-operation mixin reads the same request shape and builds its chain
from the same Oracle expression nodes. The boundary-comparison helpers and the
``_suggestion_*`` request readers live here so there is one source for how
Oracle interprets a request; each operation module keeps its own decision
logic and value class.

The three ``_valued`` / ``_no_action`` / ``_refused`` builders are this
backend's private constructors for the core suggestion values. A refusal is an
``absent`` value with a non-empty tuple of alternative operations; the reason
a property was not honoured belongs on that property's report, never on the
value itself.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import fields, is_dataclass
from datetime import date, datetime, time
from decimal import Decimal
from enum import Enum
from typing import Any, List, Optional

from rhosocial.activerecord.backend.suggestion import (
    PartitionStrategy,
    PartitionSubpartition,
    SuggestionAnswerStatus,
    SuggestionValueState,
    partition_property_reports,
)

from ....expression import Column
from ....expression.bases import BaseExpression
from ....expression.objects import Table
from ....expression.statements import (
    SubpartitionDefinitionExpression,
    PartitionDefinitionExpression,
)
from ..expression.query_parts.partition import (
    OraclePartitionMaxValue,
    OraclePartitionValue,
    OracleSubpartitionClause,
    normalize_subpartition_strategy,
)
from ..partition.plan import OraclePartitionPlan, OraclePartitionSpec

__all__ = [
    "OraclePartitionSuggestionBase",
    "_no_action",
    "_refused",
    "_valued",
]

# Sentinel for Oracle's MAXVALUE: it is a terminator, never a retention
# candidate. Kept local so no maintenance helper is needed.
_MAXVALUE = object()

# The closed strategy vocabulary is core's enum; comparing the normalised word
# against members (str-Enums) keeps the runtime word-comparison identical.
_RANGE = PartitionStrategy.RANGE
_INTERVAL = PartitionStrategy.INTERVAL
_REFERENCE = PartitionStrategy.REFERENCE
_ALL_STRATEGIES = frozenset(
    {
        PartitionStrategy.RANGE,
        PartitionStrategy.LIST,
        PartitionStrategy.HASH,
        PartitionStrategy.INTERVAL,
        PartitionStrategy.REFERENCE,
    }
)


def _get(plan: Any, name: str, default: Any = None) -> Any:
    """Read one declared field from a mapping-shaped or dataclass-shaped plan.

    The name must be a field the plan declares: an unknown name is the
    caller's typo, and answers the default rather than discovering an
    attribute at run time.
    """
    if plan is None:
        return default
    if isinstance(plan, Mapping):
        return plan.get(name, default)
    if is_dataclass(plan) and any(item.name == name for item in fields(plan)):
        return plan.__dict__.get(name, default)
    return default


def _word(strategy: Any) -> str:
    """Normalise a strategy (vocabulary member or plain word) to upper case.

    Core's ``PartitionStrategy`` member carries the word in ``.value``; a
    caller may also pass the word itself.
    """
    value = strategy.value if isinstance(strategy, Enum) else strategy
    return str(value).strip().upper()


def _comparable(value: Any) -> Any:
    """Normalise a bound value so plan values and a cutoff compare cleanly."""
    if isinstance(value, datetime):
        return value
    if isinstance(value, date):
        return datetime.combine(value, time.min)
    if isinstance(value, bool):
        return int(value)
    if isinstance(value, Decimal):
        return value
    if isinstance(value, str):
        text = value.strip()
        try:
            return datetime.fromisoformat(text)
        except ValueError:
            pass
        try:
            return datetime.combine(date.fromisoformat(text), time.min)
        except ValueError:
            return text
    return value


def _compare(left: Any, right: Any) -> int:
    try:
        if left < right:
            return -1
        if left > right:
            return 1
        return 0
    except TypeError as error:
        raise ValueError(
            f"partition bound value {left!r} is not comparable to {right!r}"
        ) from error


def _bound_value(candidate: Any) -> Any:
    """Return the HIGH_VALUE-style bound of a definition/spec, or the sentinel."""
    if candidate is None:
        return None
    if isinstance(candidate, OraclePartitionMaxValue):
        return _MAXVALUE
    if isinstance(candidate, str) and candidate.strip().upper() == "MAXVALUE":
        return _MAXVALUE
    if isinstance(candidate, PartitionDefinitionExpression):
        less_than = candidate.less_than or ()
        return _bound_value(less_than[0]) if less_than else None
    if isinstance(candidate, OraclePartitionSpec):
        if candidate.is_maxvalue:
            return _MAXVALUE
        if candidate.range_end is not None:
            return _bound_value(candidate.range_end)
    if isinstance(candidate, OraclePartitionValue):
        inner = candidate.value
        if inner is not None and inner is not candidate:
            return _bound_value(inner)
    return candidate


def _valued(
    request: Any,
    suggestion_class: Any,
    operations: Any,
    honoured: Any = (),
    reasons: Any = None,
) -> Any:
    """Build one operation's satisfied, valued answer."""
    return suggestion_class(
        status=SuggestionAnswerStatus.SATISFIED,
        state=SuggestionValueState.VALUED,
        operations=tuple(operations),
        property_reports=partition_property_reports(request.requested, honoured, reasons),
    )


def _no_action(request: Any, suggestion_class: Any, honoured: Any = (), reasons: Any = None) -> Any:
    """Build a satisfied answer for which no statement is necessary."""
    return suggestion_class(
        status=SuggestionAnswerStatus.SATISFIED,
        state=SuggestionValueState.ABSENT,
        property_reports=partition_property_reports(request.requested, honoured, reasons),
    )


def _refused(
    request: Any,
    suggestion_class: Any,
    alternatives: Any = None,
    honoured: Any = (),
    reasons: Any = None,
) -> Any:
    """Build an absent refusal whose alternatives are partition operations.

    Omitting ``alternatives`` means "ask for this operation again with the
    missing or corrected input". Callers use an explicit tuple when Oracle
    offers a different operation for the same intent.
    """
    if alternatives is None:
        alternatives = (request.operation,)
    report_reasons = {
        name: "Oracle cannot honour this property for the requested operation"
        for name in request.requested
    }
    report_reasons.update(reasons or {})
    return suggestion_class(
        status=SuggestionAnswerStatus.REFUSED,
        state=SuggestionValueState.ABSENT,
        alternatives=tuple(alternatives),
        property_reports=partition_property_reports(request.requested, honoured, report_reasons),
    )


class OraclePartitionSuggestionBase:
    """Plan readers shared by Oracle's per-operation suggestion mixins."""

    def _suggestion_table(self, plan: Any) -> Optional[Table]:
        target = _get(plan, "table")
        if isinstance(target, Table):
            return target
        if target is None:
            target = _get(plan, "parent")
        if target is None:
            nested = _get(plan, "plan")
            if nested is not None:
                target = _get(nested, "parent")
        if isinstance(target, str) and target.strip():
            return Table(self, target, schema_name=_get(plan, "schema"))
        return None

    def _suggestion_keys(self, plan: Any) -> Optional[List[BaseExpression]]:
        raw = _get(plan, "keys")
        if raw is None:
            columns = _get(plan, "columns")
            if columns is None:
                return None
            raw = (columns,) if isinstance(columns, str) else columns
        try:
            items = list(raw)
        except TypeError:
            return None
        keys: List[BaseExpression] = []
        for key in items:
            if isinstance(key, BaseExpression):
                keys.append(key)
            elif isinstance(key, str) and key.strip():
                keys.append(Column(self, key))
            else:
                return None
        return keys or None

    def _suggestion_definitions(
        self, plan: Any, name: str = "definitions"
    ) -> Optional[List[PartitionDefinitionExpression]]:
        raw = _get(plan, name)
        if raw is None:
            return None
        try:
            values = list(raw)
        except TypeError:
            return None
        if not values or not all(
            isinstance(value, PartitionDefinitionExpression) for value in values
        ):
            return None
        return values

    def _suggestion_specs(self, plan: Any, through: Any = None) -> Optional[tuple]:
        candidate = _get(plan, "plan") or plan
        if not isinstance(candidate, OraclePartitionPlan):
            return None
        try:
            return tuple(candidate.iter_specs(through=through))
        except (TypeError, ValueError):
            return None

    def _suggestion_subpartition_by(self, request: Any) -> Optional[OracleSubpartitionClause]:
        """Read the request's subpartition declaration as an Oracle clause.

        The typed route is the request's ``subpartition`` field: a core
        ``PartitionSubpartition`` whose ``strategy`` / ``keys`` / ``count`` /
        ``definitions`` become the ``OracleSubpartitionClause``. The legacy
        route -- a plan that carries a ready ``subpartition_by`` clause --
        still passes through unchanged. Anything else (a strategy Oracle does
        not subpartition by, a non-expression key, a rejected count) yields
        ``None``, which the caller treats as "no subpartitioning".
        """
        typed = _get(request, "subpartition", None)
        if typed is not None:
            return self._typed_subpartition_clause(typed)
        value = _get(request, "subpartition_by", None)
        if value is None or isinstance(value, OracleSubpartitionClause):
            return value
        return None

    def _typed_subpartition_clause(self, typed: Any) -> Optional[OracleSubpartitionClause]:
        """Convert one ``PartitionSubpartition`` into an Oracle clause.

        Column names become ``Column`` expressions and an already-built key
        node passes through. A strategy Oracle cannot spell (or an invalid
        count / definition set) declines with ``None`` rather than raising:
        the caller then reports a request it could not fully honour.
        """
        if not isinstance(typed, PartitionSubpartition):
            return None
        try:
            strategy = normalize_subpartition_strategy(typed.strategy)
        except (TypeError, ValueError):
            return None
        keys: List[BaseExpression] = []
        for key in typed.keys:
            if isinstance(key, BaseExpression):
                keys.append(key)
            elif isinstance(key, str) and key.strip():
                keys.append(Column(self, key))
            else:
                return None
        templates: Optional[List[SubpartitionDefinitionExpression]] = None
        if typed.definitions:
            if not all(
                isinstance(definition, SubpartitionDefinitionExpression)
                for definition in typed.definitions
            ):
                return None
            templates = list(typed.definitions)
        try:
            return OracleSubpartitionClause(
                self, strategy, keys=keys or None, count=typed.count, templates=templates
            )
        except (TypeError, ValueError):
            return None


__all__.append("PartitionOperation")
