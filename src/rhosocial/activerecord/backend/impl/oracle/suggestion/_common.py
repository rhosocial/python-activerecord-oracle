# src/rhosocial/activerecord/backend/impl/oracle/suggestion/_common.py
"""Shared helpers and the common base for Oracle's partition suggestion mixins.

The eight ``suggest_partition_*`` mixins are split one-per-file, but they all
read the same ``PartitionRequest`` and build their expression chains from the
same nodes. The boundary-comparison helpers and the ``_suggestion_*`` request
readers live here so there is a single source for how Oracle interprets a
suggestion request; each mixin keeps only its own ``suggest_partition_<x>()``
method and the imports that method needs.
"""

from __future__ import annotations

from collections.abc import Mapping
from datetime import date, datetime, time
from decimal import Decimal
from typing import Any, List, Optional

from rhosocial.activerecord.backend.suggestion import PartitionStrategy

from ....expression import Column
from ....expression.bases import BaseExpression
from ....expression.objects import Table
from ....expression.statements import (
    PartitionDefinitionExpression,
    SubpartitionDefinitionExpression,
)
from ..expression.query_parts.partition import (
    OraclePartitionMaxValue,
    OracleSubpartitionClause,
    normalize_subpartition_strategy,
)

__all__ = ["OraclePartitionSuggestionBase"]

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
    """Read one field from a mapping-shaped or attribute-shaped plan."""
    if plan is None:
        return default
    if isinstance(plan, Mapping):
        return plan.get(name, default)
    return getattr(plan, name, default)


def _word(strategy: Any) -> str:
    """Normalise a strategy clause (or a vocabulary member) to an upper-case word.

    A ``PartitionByClause`` carries the word in ``.word`` (core's clause nodes
    expose it through ``.method``); core's ``PartitionStrategy`` member carries
    it in ``.value``. Reading all three keeps the suggestion runtime speaking
    one word whether the request holds a clause node or the enum member.
    """
    value = getattr(
        strategy,
        "word",
        getattr(strategy, "method", getattr(strategy, "value", strategy)),
    )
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
    if getattr(candidate, "is_maxvalue", False):
        return _MAXVALUE
    less_than = getattr(candidate, "less_than", None)
    if less_than:
        return _bound_value(less_than[0])
    range_end = getattr(candidate, "range_end", None)
    if range_end is not None:
        return _bound_value(range_end)
    inner = getattr(candidate, "value", None)
    if inner is not None and inner is not candidate:
        return _bound_value(inner)
    return candidate


class OraclePartitionSuggestionBase:
    """Plan readers shared by all eight Oracle partition suggestion mixins."""

    def _suggestion_table(self, plan: Any) -> Optional[Table]:
        target = _get(plan, "table")
        if isinstance(target, Table):
            return target
        if target is None:
            target = _get(plan, "parent")
        if target is None:
            nested = _get(plan, "plan")
            if nested is not None:
                target = getattr(nested, "parent", None)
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
        iterator = getattr(candidate, "iter_specs", None)
        if iterator is None:
            return None
        try:
            return tuple(iterator(through=through))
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
        if not all(hasattr(typed, name) for name in ("strategy", "keys", "count", "definitions")):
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
