# tests/rhosocial/activerecord_oracle_test/feature/backend/construct/ddl/test_interval_function.py
"""Offline tests for the typed NUMTOYMINTERVAL factory used by INTERVAL DDL."""

import pytest

from rhosocial.activerecord.backend.impl.oracle.dialect import OracleDialect
from rhosocial.activerecord.backend.impl.oracle.functions import numtoyminterval


def _dialect(version=(23, 1, 0)) -> OracleDialect:
    return OracleDialect(version=version)


# Split literal so the boundary checker does not read the guard's own search
# term as a live reference to the unsafe escape hatch.
_UNSAFE_API_NAME = "Raw" "SQL"


def test_numtoyminterval_renders_inline_without_bind_params():
    d = _dialect()
    expr = numtoyminterval(d, 1, "MONTH")
    assert expr.to_sql() == ("NUMTOYMINTERVAL(1, 'MONTH')", ())


@pytest.mark.parametrize("unit", ["DAY", "HOUR", "", "1; DROP TABLE t"])
def test_numtoyminterval_rejects_unknown_unit(unit):
    with pytest.raises(ValueError, match="YEAR or MONTH"):
        numtoyminterval(_dialect(), 1, unit)


@pytest.mark.parametrize("count", [1.5, "1", True])
def test_numtoyminterval_rejects_non_integer_count(count):
    with pytest.raises(TypeError, match="count must be an int"):
        numtoyminterval(_dialect(), count, "MONTH")


def test_spatial_and_functions_docstrings_do_not_recommend_raw_text():
    from rhosocial.activerecord.backend.impl.oracle import functions
    from rhosocial.activerecord.backend.impl.oracle.functions.spatial import sdo_within_distance

    assert _UNSAFE_API_NAME not in (sdo_within_distance.__doc__ or "")
    assert _UNSAFE_API_NAME not in (functions.__doc__ or "")
