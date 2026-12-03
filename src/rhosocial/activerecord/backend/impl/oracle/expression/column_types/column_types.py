# src/rhosocial/activerecord/backend/impl/oracle/expression/column_types.py
"""Oracle's own column classes.

A column class is an *operation surface*: it says what a value held in a column
can be asked to do. Core narrows by the Python type (``str`` -> StringColumn,
``dict`` -> JSONColumn), and those classes deliberately promise only what every
backend can execute. Oracle carries value families the framework has no core
class for -- ``ROWID`` / ``UROWID`` -- and richer spellings for the ones it
does (``SDO_GEOMETRY``, ``VECTOR``, the interval types).

These are expressions: they render SQL through the dialect, so they live in the
backend's ``expression`` package. :mod:`..column_types` re-exports them for the
model-facing import path.

Each class inherits the core class that carries the right operation floor
(``OracleSdoGeometryColumn(GeometryColumn)``), or ``ColumnBase`` when the
family has no core class at all (``ROWID``). Oracle's own operations --
``SDO_*``, the vector distance functions -- are added here as they are
measured; until then the class states the same floor the core class does,
which is the honest minimum rather than a promise the server refuses.

``ORACLE_SPECIFIC_COLUMN_TYPES`` in :mod:`..mixins.column_type` keys these by the
value class they answer for, so a field annotated with one of Oracle's own
value types resolves without a declaration.
"""

from typing import TYPE_CHECKING

from rhosocial.activerecord.backend.dialect.exceptions import UnsupportedFeatureError
from rhosocial.activerecord.backend.expression.column_types import (
    ColumnBase,
    GeometryColumn,
    IntervalColumn,
    VectorColumn,
    XMLColumn,
)

if TYPE_CHECKING:  # pragma: no cover
    from rhosocial.activerecord.backend.expression.bases.bases import BaseExpression


def _supports_spatial_type(dialect) -> bool:
    """Read the spatial-type capability the dialect declares as a real method."""
    return dialect.supports_spatial_type()


_CAPABILITY_CHECKS = {
    "supports_spatial_type": _supports_spatial_type,
}


def _require(dialect, switch: str) -> None:
    """Fail loudly, and by name, when the server does not answer a capability.

    The switch names a declared capability; the explicit table above binds each
    name to the method that reads it. Nothing is discovered by spelling.
    """
    answer = _CAPABILITY_CHECKS[switch](dialect)
    if not answer:
        raise UnsupportedFeatureError(
            type(dialect).__name__,
            switch,
            f"this operation needs the {switch}() capability",
        )


class OracleSdoGeometryColumn(GeometryColumn):
    """A column holding ``SDO_GEOMETRY``.

    ``SDO_RELATE`` / ``SDO_WITHIN_DISTANCE`` and the rest of the spatial
    operator family belong here; the core class states only the shared column
    surface until they are measured.
    """

    def distance_to(self, other) -> "BaseExpression":
        """``SDO_GEOM.SDO_DISTANCE(col, other)``."""
        _require(self._dialect, "supports_spatial_type")
        from ...functions.spatial import sdo_geom_distance

        return sdo_geom_distance(self._dialect, self, other)

    def within_distance(self, other, distance: float) -> "BaseExpression":
        """``SDO_WITHIN_DISTANCE(col, other, distance=...)`` as a predicate."""
        _require(self._dialect, "supports_spatial_type")
        from ...functions.spatial import sdo_within_distance

        return sdo_within_distance(self._dialect, self, other, distance)

    def contains(self, other) -> "BaseExpression":
        """``SDO_CONTAINS(col, other)`` as a predicate."""
        _require(self._dialect, "supports_spatial_type")
        from ...functions.spatial import sdo_contains

        return sdo_contains(self._dialect, self, other)

    def inside(self, other) -> "BaseExpression":
        """``SDO_INSIDE(col, other)`` as a predicate."""
        _require(self._dialect, "supports_spatial_type")
        from ...functions.spatial import sdo_inside

        return sdo_inside(self._dialect, self, other)

    def relate(self, other, mask: str = "ANYINTERACT") -> "BaseExpression":
        """``SDO_RELATE(col, other, mask=...)`` as a predicate."""
        _require(self._dialect, "supports_spatial_type")
        from ...functions.spatial import sdo_relate

        return sdo_relate(self._dialect, self, other, mask)


class OracleVectorColumn(VectorColumn):
    """A column holding a 23ai+ ``VECTOR``.

    The distance functions (``VECTOR_DISTANCE`` and friends) belong here; the
    core class states only the shared column surface.
    """


class OracleIntervalColumn(IntervalColumn):
    """A column holding ``INTERVAL DAY TO SECOND`` or ``INTERVAL YEAR TO MONTH``.

    Oracle has had these natively since 8i, so the class names the value; the
    interval arithmetic and ``EXTRACT`` spelling are Oracle's and are added
    here as they are measured.
    """


class OracleRowIdColumn(ColumnBase):
    """A column holding ``ROWID`` or ``UROWID``.

    A physical row address is neither a number nor text: it identifies a row
    and nothing else, so the class starts from the column surface.
    """

    @property
    def format_method(self) -> str:
        """The dialect formatting method that renders this column."""
        return "format_column"


class OracleXmlColumn(XMLColumn):
    """A column holding ``XMLType``.

    Inherits the core XML surface: casting and null tests, but no comparison --
    ``XMLType`` has no equality operator either.
    """


__all__ = [
    "OracleSdoGeometryColumn",
    "OracleVectorColumn",
    "OracleIntervalColumn",
    "OracleRowIdColumn",
    "OracleXmlColumn",
]
