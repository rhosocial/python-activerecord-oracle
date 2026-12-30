# src/rhosocial/activerecord/backend/impl/oracle/mixins/datetime_op.py
"""Oracle date/time expression formatting mixin."""

from enum import Enum
from typing import Any, Tuple, TYPE_CHECKING

from rhosocial.activerecord.backend.dialect.exceptions import UnsupportedFeatureError

if TYPE_CHECKING:  # pragma: no cover
    from rhosocial.activerecord.backend.expression.functions.datetime import (
        DateTruncExpression,
        DatetimeAddExpression,
        DatetimeDiffExpression,
        DatetimeSubtractExpression,
        IntervalExpression,
        SecondsBetweenExpression,
    )


def _word(value: Any) -> Any:
    """The word a datetime field or interval unit *is*, whichever way it came.

    A parameter typed as a word-or-enum arrives either as the member (the
    constructor normalized it) or as the bare word an artifact carries and the
    constructor read back. Both are legitimate, so the reader asks which it
    has rather than reaching for one attribute name: a member carries the
    word in ``.value`` and a word has no such attribute, and the failure that
    produces -- ``'str' object has no attribute 'value'``, from inside the
    formatter -- names neither the field nor the node that held it.
    """
    return value.value if isinstance(value, Enum) else value


class OracleDateTimeMixin:
    """Oracle-specific date/time expression formatters.

    Provides Oracle-flavoured implementations of date_trunc, interval
    expressions, and datetime arithmetic that differ from the generic
    ``DateTimeMixin`` defaults.

    Each ends with ``self.apply_alias(...)``, the core's post-format hook. It was
    once ``self._apply_value_expression_modifiers(...)``, a method the core
    expression mixin defined; core replaced it when it split cast application
    from aliasing, and this file kept calling the old name. Nothing in the
    backend's own tests formatted a date/time expression, so the five formatters
    here raised ``AttributeError`` on first use rather than failing a create --
    the shape of defect the expression matrix exists to catch, found the first
    time the matrix classified a format failure instead of swallowing it.
    """

    __capability_kind__ = "container"

    def format_date_trunc_expression(self, expr: "DateTruncExpression") -> Tuple[str, Tuple]:
        source_sql, source_params = expr.source.to_sql()
        formats = {
            "year": "YYYY",
            "month": "MM",
            "day": "DD",
            "hour": "HH24",
            "minute": "MI",
        }
        field = _word(expr.field)
        if field == "second":
            sql = source_sql
        elif field in formats:
            sql = f"TRUNC({source_sql}, '{formats[field]}')"
        else:
            raise UnsupportedFeatureError(
                self.name, f"date_trunc({field})"
            )
        return self.apply_alias(sql, source_params, expr)

    def format_interval_expression(self, expr: "IntervalExpression") -> Tuple[str, Tuple]:
        unit = _word(expr.unit).upper()
        if unit in {"YEAR", "MONTH"}:
            sql = f"NUMTOYMINTERVAL({self.p()}, '{unit}')"
        elif unit == "WEEK":
            sql = f"NUMTODSINTERVAL({self.p()} * 7, 'DAY')"
        else:
            sql = f"NUMTODSINTERVAL({self.p()}, '{unit}')"
        return self.apply_alias(sql, (expr.value,), expr)

    def format_datetime_add_expression(self, expr: "DatetimeAddExpression") -> Tuple[str, Tuple]:
        source_sql, source_params = expr.source.to_sql()
        interval_sql, interval_params = expr.interval.to_sql()
        sql = f"{source_sql} + {interval_sql}"
        return self.apply_alias(
            sql, source_params + interval_params, expr
        )

    def format_datetime_subtract_expression(self, expr: "DatetimeSubtractExpression") -> Tuple[str, Tuple]:
        source_sql, source_params = expr.source.to_sql()
        interval_sql, interval_params = expr.interval.to_sql()
        sql = f"{source_sql} - {interval_sql}"
        return self.apply_alias(
            sql, source_params + interval_params, expr
        )

    def format_datetime_diff_expression(self, expr: "DatetimeDiffExpression") -> Tuple[str, Tuple]:
        """Difference between two dates, in the unit asked for.

        Oracle cannot subtract one DATE from another -- the ``-`` operator is
        defined for numbers and intervals, and ``end - start`` on two dates is
        an ORA-00932. The difference has to be taken through an interval, which
        is what every unit here is expressed as: seconds by default, divided
        down for the finer units.
        """
        start_sql, start_params = expr.start.to_sql()
        end_sql, end_params = expr.end.to_sql()
        unit = expr.unit.value
        # Seconds is the unit Oracle can express directly; the rest divide it.
        divisors = {"day": None, "hour": 3600, "minute": 60,
                    "second": 1, "week": 604800}
        if unit in divisors:
            seconds = (
                f"(ROUND((CAST({end_sql} AS DATE) - CAST({start_sql} AS DATE))"
                f" * 86400))"
            )
            if divisors[unit] and divisors[unit] != 1:
                seconds = f"({seconds} / {divisors[unit]})"
            sql = seconds
        elif unit == "month":
            sql = f"MONTHS_BETWEEN({end_sql}, {start_sql})"
        else:
            sql = f"(MONTHS_BETWEEN({end_sql}, {start_sql}) / 12)"
        return self.apply_alias(sql, end_params + start_params, expr)

    def format_seconds_between_expression(self, expr: "SecondsBetweenExpression") -> Tuple[str, Tuple]:
        """Signed, fractional seconds from ``expr.start`` to ``expr.end``.

        Oracle's ``-`` is not a seconds count. Two DATE values subtract to a
        NUMBER of days, a subtraction involving a TIMESTAMP yields an
        INTERVAL DAY TO SECOND, and an interval cannot be multiplied into a
        number. Both operands are therefore cast to ``TIMESTAMP(9)`` -- which
        makes the spelling independent of the column type and keeps the
        nanosecond place that a bare ``TIMESTAMP`` cast rounds to microseconds
        -- and the interval is summed out of its components. ``EXTRACT(SECOND
        FROM ...)`` answers with a fraction, and on a negative interval every
        component carries the sign (measured on 23.26.1: ``-1.5`` seconds is
        ``(0, 0, 0, -1.5)``; ``-2d 3h 4m 5.25s`` is ``(-2, -3, -4, -5.25)``), so
        the sum is the signed duration.

        ``end`` is written before ``start`` in each of the four component
        extractions, so its bind parameters come first and are repeated once
        per extraction; bind order follows the SQL, not the constructor's
        argument order.

        ``CAST`` truncates a TIMESTAMP WITH TIME ZONE to its wall-clock
        reading rather than its instant, so a value carrying a zone is
        compared after that truncation. This is a documented limitation of
        the formatting, not a silent guess.
        """
        start_sql, start_params = expr.start.to_sql()
        end_sql, end_params = expr.end.to_sql()
        difference = (
            f"(CAST({end_sql} AS TIMESTAMP(9))"
            f" - CAST({start_sql} AS TIMESTAMP(9)))"
        )
        sql = (
            f"(EXTRACT(DAY FROM {difference}) * 86400"
            f" + EXTRACT(HOUR FROM {difference}) * 3600"
            f" + EXTRACT(MINUTE FROM {difference}) * 60"
            f" + EXTRACT(SECOND FROM {difference}))"
        )
        params = (end_params + start_params) * 4
        return self.apply_alias(sql, params, expr)
