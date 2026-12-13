# src/rhosocial/activerecord/backend/impl/oracle/protocols/driver_values.py
"""Protocols for the value shapes the Oracle driver and wrappers hand back.

Each one names a behaviour an adapter or backend reads from a value whose
concrete class belongs to ``oracledb`` or to this package's ``type_values``
wrappers. Declaring the shape lets a caller branch on ``isinstance`` instead
of probing for an attribute by name.
"""

from typing import Any, Protocol, runtime_checkable


@runtime_checkable
class Readable(Protocol):
    """A value that exposes its payload through ``read()`` (LOB-likes)."""

    def read(self) -> Any: ...


@runtime_checkable
class ToString(Protocol):
    """A value that renders itself as a string."""

    def to_string(self) -> str: ...


@runtime_checkable
class ToConstructorSql(Protocol):
    """A value that renders itself as a SQL constructor."""

    def to_constructor_sql(self) -> str: ...


@runtime_checkable
class ToTimedelta(Protocol):
    """A value that can express itself as a ``timedelta``."""

    def to_timedelta(self) -> Any: ...


@runtime_checkable
class YearMonthInterval(Protocol):
    """A value carrying a year/month pair (``oracledb.IntervalYM``)."""

    years: int
    months: int


@runtime_checkable
class Coded(Protocol):
    """A driver error object that carries its ORA number as ``code``."""

    code: Any


@runtime_checkable
class SdoGeomToWkt(Protocol):
    """A geometry value that serializes itself as well-known text."""

    def sdo_geom_to_wkt(self) -> str: ...
