# tests/rhosocial/activerecord_oracle_test/feature/backend/construct/ddl/test_partition_phase5bcd.py
"""Phase 5 sub-phases B/C/D tests: INTERVAL / REFERENCE / COMPOSITE.

Verifies expression construction (SQL shape + parameter order) and
capability gating for the Oracle-specific partition strategies. Real
Oracle execution is covered in ``test_oracle_partition_phase5_real.py``.
"""

import pytest

from rhosocial.activerecord.backend.expression import Column, Parameter
from rhosocial.activerecord.backend.expression.statements import (
    PartitionDefinitionExpression,
    SubpartitionDefinitionExpression,
)
from rhosocial.activerecord.backend.expression.functions import FunctionCall
from rhosocial.activerecord.backend.impl.oracle.functions import numtoyminterval
from rhosocial.activerecord.backend.dialect.exceptions import UnsupportedFeatureError
from rhosocial.activerecord.backend.impl.oracle.dialect import OracleDialect
from rhosocial.activerecord.backend.impl.oracle.expression.query_parts.partition import (
    OracleIntervalPartitionClause,
    OraclePartitionByHash,
    OraclePartitionByList,
    OraclePartitionByRange,
    OraclePartitionMaxValue,
    OraclePartitionValue,
    OracleReferencePartitionClause,
    OracleSubpartitionClause,
    OracleSubpartitionStrategy,
)


def _dialect(version=(23, 1, 0)) -> OracleDialect:
    return OracleDialect(version=version)


# Split literal so the boundary checker does not read the guard's own search
# term as a live reference to the unsafe escape hatch.
_UNSAFE_API_NAME = "Raw" "SQL"


# ---------------------------------------------------------------------------
# INTERVAL (sub-phase B)
# ---------------------------------------------------------------------------


class TestOracleIntervalPartition:
    """Oracle INTERVAL partitioning (11g+) expression construction."""

    def test_interval_basic(self):
        d = _dialect()
        c = OracleIntervalPartitionClause(
            d,
            [Column(d, "created_at")],
            interval=numtoyminterval(d, 1, "YEAR"),
            partitions=[
                PartitionDefinitionExpression(
                    d, name="p0", less_than=[OraclePartitionValue(d, "2026-01-01")]
                ),
            ],
        )
        sql, params = c.to_sql()
        expected_sql = (
            " PARTITION BY RANGE (\"CREATED_AT\") INTERVAL (NUMTOYMINTERVAL(1, 'YEAR')) "
            "(PARTITION \"P0\" VALUES LESS THAN ('2026-01-01'))"
        )
        assert sql == expected_sql
        assert params == ()

    def test_interval_requires_single_key_column(self):
        d = _dialect()
        with pytest.raises(ValueError, match="exactly one"):
            OracleIntervalPartitionClause(
                d,
                [Column(d, "a"), Column(d, "b")],
                interval=numtoyminterval(d, 1, "MONTH"),
                partitions=[
                    PartitionDefinitionExpression(
                        d, name="p0", less_than=[OraclePartitionValue(d, 1)]
                    )
                ],
            )

    def test_interval_requires_seed_partition(self):
        d = _dialect()
        with pytest.raises(ValueError, match="seed partition"):
            OracleIntervalPartitionClause(
                d,
                [Column(d, "created_at")],
                interval=numtoyminterval(d, 1, "MONTH"),
                partitions=[],
            )

    def test_interval_rejects_parameterized_expression(self):
        """INTERVAL expression must not produce bind parameters (Oracle DDL)."""
        d = _dialect()
        c = OracleIntervalPartitionClause(
            d,
            [Column(d, "created_at")],
            interval=Parameter(d, "x"),  # Parameter -> parameterized
            partitions=[
                PartitionDefinitionExpression(d, name="p0", less_than=[OraclePartitionValue(d, 1)])
            ],
        )
        with pytest.raises(ValueError, match="bind parameters"):
            c.to_sql()

    def test_interval_clause_still_accepts_caller_built_expression(self):
        """宽松入参：调用方自建 FunctionCall 可直接作为 interval，不加 isinstance 门。"""
        d = _dialect()
        caller_expr = FunctionCall(
            d,
            "NUMTOYMINTERVAL",
            Parameter(d, 1, inline=True),
            Parameter(d, "MONTH", inline=True),
        )
        clause = OracleIntervalPartitionClause(
            d,
            [Column(d, "created_at")],
            interval=caller_expr,
            partitions=[
                PartitionDefinitionExpression(d, name="p0", less_than=[OraclePartitionValue(d, 1)])
            ],
        )
        assert "INTERVAL (NUMTOYMINTERVAL(1, 'MONTH'))" in clause.to_sql()[0]

    def test_interval_bind_param_error_message_names_typed_build(self):
        d = _dialect()
        clause = OracleIntervalPartitionClause(
            d,
            [Column(d, "created_at")],
            interval=Parameter(d, "x"),
            partitions=[
                PartitionDefinitionExpression(d, name="p0", less_than=[OraclePartitionValue(d, 1)])
            ],
        )
        with pytest.raises(ValueError) as exc:
            clause.to_sql()
        message = str(exc.value)
        assert "typed expression" in message
        assert "numtoyminterval" in message
        assert _UNSAFE_API_NAME not in message

    def test_interval_pre_11g_raises(self):
        d = OracleDialect(version=(10, 0, 0))
        c = OracleIntervalPartitionClause(
            d,
            [Column(d, "created_at")],
            interval=numtoyminterval(d, 1, "MONTH"),
            partitions=[
                PartitionDefinitionExpression(d, name="p0", less_than=[OraclePartitionValue(d, 1)])
            ],
        )
        with pytest.raises(UnsupportedFeatureError):
            c.to_sql()

    def test_interval_capability_gating(self):
        # INTERVAL partitioning baseline is Oracle 11g (11.1.0).
        assert _dialect((11, 1, 0)).supports_interval_partitioning() is True
        assert _dialect((11, 0, 0)).supports_interval_partitioning() is False
        assert _dialect((10, 9, 0)).supports_interval_partitioning() is False

    def test_interval_must_be_baseexpression(self):
        d = _dialect()
        with pytest.raises(TypeError):
            OracleIntervalPartitionClause(
                d,
                [Column(d, "created_at")],
                interval="not an expression",  # type: ignore[arg-type]
                partitions=[
                    PartitionDefinitionExpression(
                        d, name="p0", less_than=[OraclePartitionValue(d, 1)]
                    )
                ],
            )


# ---------------------------------------------------------------------------
# REFERENCE (sub-phase C)
# ---------------------------------------------------------------------------


class TestOracleReferencePartition:
    """Oracle REFERENCE partitioning (11g+) expression construction."""

    def test_reference_basic(self):
        d = _dialect()
        r = OracleReferencePartitionClause(d, "fk_orders_customer")
        sql, params = r.to_sql()
        assert sql == ' PARTITION BY REFERENCE ("FK_ORDERS_CUSTOMER")'
        assert params == ()

    def test_reference_identifier_quoted(self):
        d = _dialect()
        r = OracleReferencePartitionClause(d, "my_fk")
        sql, _ = r.to_sql()
        assert "MY_FK" in sql

    def test_reference_empty_constraint_raises(self):
        d = _dialect()
        with pytest.raises(ValueError):
            OracleReferencePartitionClause(d, "")

    def test_reference_non_string_constraint_raises(self):
        d = _dialect()
        with pytest.raises(ValueError):
            OracleReferencePartitionClause(d, None)  # type: ignore[arg-type]

    def test_reference_pre_11g_raises(self):
        d = OracleDialect(version=(10, 0, 0))
        r = OracleReferencePartitionClause(d, "fk_x")
        with pytest.raises(UnsupportedFeatureError):
            r.to_sql()

    def test_reference_capability_gating(self):
        # REFERENCE partitioning baseline is Oracle 11g (11.1.0).
        assert _dialect((11, 1, 0)).supports_reference_partitioning() is True
        assert _dialect((11, 0, 0)).supports_reference_partitioning() is False
        assert _dialect((10, 9, 0)).supports_reference_partitioning() is False

    def test_reference_has_no_keys(self):
        """REFERENCE partitioning has no partition key columns."""
        d = _dialect()
        r = OracleReferencePartitionClause(d, "fk_x")
        assert r.keys == []


# ---------------------------------------------------------------------------
# COMPOSITE / subpartitioning (sub-phase D)
# ---------------------------------------------------------------------------


class TestOracleCompositePartition:
    """Oracle composite partitioning (subpartitioning) expression construction."""

    def test_range_hash_composite(self):
        d = _dialect()
        sub = OracleSubpartitionClause(
            d, OracleSubpartitionStrategy.HASH, keys=[Column(d, "id")], count=2
        )
        c = OraclePartitionByRange(
            d,
            [Column(d, "created_at")],
            subpartition_by=sub,
            partitions=[
                PartitionDefinitionExpression(
                    d,
                    name="p1",
                    less_than=[OraclePartitionValue(d, "2026-01-01")],
                ),
                PartitionDefinitionExpression(
                    d,
                    name="p2",
                    less_than=[OraclePartitionMaxValue(d)],
                ),
            ],
        )
        sql, params = c.to_sql()
        assert 'PARTITION BY RANGE ("CREATED_AT")' in sql
        assert 'SUBPARTITION BY HASH ("ID") SUBPARTITIONS 2' in sql
        assert "PARTITION \"P1\" VALUES LESS THAN ('2026-01-01')" in sql
        assert 'PARTITION "P2" VALUES LESS THAN (MAXVALUE)' in sql
        assert params == ()

    def test_range_hash_composite_with_explicit_subpartitions(self):
        d = _dialect()
        sub = OracleSubpartitionClause(
            d, OracleSubpartitionStrategy.HASH, keys=[Column(d, "id")], count=2
        )
        c = OraclePartitionByRange(
            d,
            [Column(d, "created_at")],
            subpartition_by=sub,
            partitions=[
                PartitionDefinitionExpression(
                    d,
                    name="p1",
                    less_than=[OraclePartitionValue(d, "2026-01-01")],
                    subpartitions=[
                        SubpartitionDefinitionExpression(d, name="p1_sub1"),
                        SubpartitionDefinitionExpression(d, name="p1_sub2"),
                    ],
                ),
                PartitionDefinitionExpression(
                    d,
                    name="p2",
                    less_than=[OraclePartitionValue(d, "2027-01-01")],
                ),
            ],
        )
        sql, _ = c.to_sql()
        assert '(SUBPARTITION "P1_SUB1", SUBPARTITION "P1_SUB2")' in sql

    def test_list_hash_composite(self):
        d = _dialect()
        sub = OracleSubpartitionClause(
            d, OracleSubpartitionStrategy.HASH, keys=[Column(d, "id")], count=3
        )
        c = OraclePartitionByList(
            d,
            [Column(d, "region")],
            subpartition_by=sub,
            partitions=[
                PartitionDefinitionExpression(
                    d,
                    name="p_east",
                    in_values=[OraclePartitionValue(d, "EAST")],
                ),
            ],
        )
        sql, _ = c.to_sql()
        assert 'PARTITION BY LIST ("REGION")' in sql
        assert 'SUBPARTITION BY HASH ("ID") SUBPARTITIONS 3' in sql

    def test_subpartition_by_list_template(self):
        d = _dialect()
        sub = OracleSubpartitionClause(
            d, OracleSubpartitionStrategy.LIST, keys=[Column(d, "region")]
        )
        sql, _ = sub.to_sql()
        assert sql == ' SUBPARTITION BY LIST ("REGION")'

    def test_subpartition_by_range_template(self):
        d = _dialect()
        sub = OracleSubpartitionClause(d, OracleSubpartitionStrategy.RANGE, keys=[Column(d, "id")])
        sql, _ = sub.to_sql()
        assert sql == ' SUBPARTITION BY RANGE ("ID")'

    def test_subpartition_count_must_be_positive(self):
        d = _dialect()
        with pytest.raises(ValueError):
            OracleSubpartitionClause(
                d, OracleSubpartitionStrategy.HASH, keys=[Column(d, "id")], count=0
            )

    def test_subpartition_count_rejects_bool(self):
        d = _dialect()
        with pytest.raises(TypeError):
            OracleSubpartitionClause(
                d, OracleSubpartitionStrategy.HASH, keys=[Column(d, "id")], count=True
            )

    def test_subpartition_strategy_must_be_word_or_member(self):
        """A word that names a member is accepted; a word that names none is not.

        ``ValueError`` rather than ``TypeError`` because the parameter is a
        word-or-enum: the constructor normalizes a word to its member, so a
        node read back out of an artifact -- which carries the word -- builds.
        A word naming no member is a value problem, not a type problem.

        This used to assert that ``"HASH"`` was refused, which was really
        asserting that the word form had not been taught yet: ``HASH`` is a
        valid member. Both halves are pinned here, so the acceptance cannot
        regress into "refuses every word" and the refusal cannot regress into
        "accepts any word".
        """
        d = _dialect()
        # The accepted half: the word, spelled the way an artifact carries it.
        OracleSubpartitionClause(d, "HASH", keys=[Column(d, "id")])
        OracleSubpartitionClause(d, OracleSubpartitionStrategy.HASH, keys=[Column(d, "id")])
        # The refused half, with a word naming no member at all.
        with pytest.raises(ValueError, match="unsupported subpartition strategy"):
            OracleSubpartitionClause(
                d, "NOT A STRATEGY", keys=[Column(d, "id")]  # type: ignore[arg-type]
            )

    def test_subpartition_definition_with_less_than(self):
        d = _dialect()
        sub_def = SubpartitionDefinitionExpression(
            d, name="sub1", less_than=[OraclePartitionValue(d, 100)]
        )
        sql, _ = d.format_subpartition_definition(sub_def)
        assert sql == 'SUBPARTITION "SUB1" VALUES LESS THAN (100)'

    def test_subpartition_definition_with_in_values(self):
        d = _dialect()
        sub_def = SubpartitionDefinitionExpression(
            d, name="sub1", in_values=[OraclePartitionValue(d, "EAST")]
        )
        sql, _ = d.format_subpartition_definition(sub_def)
        assert sql == "SUBPARTITION \"SUB1\" VALUES ('EAST')"

    def test_subpartition_definition_name_required(self):
        d = _dialect()
        with pytest.raises(ValueError):
            SubpartitionDefinitionExpression(d, name="")

    def test_subpartitioning_capability_gating(self):
        assert _dialect((11, 0, 0)).supports_subpartitioning() is True
        assert _dialect((10, 0, 0)).supports_subpartitioning() is False

    def test_subpartitioning_pre_11g_raises(self):
        d = OracleDialect(version=(10, 0, 0))
        sub = OracleSubpartitionClause(
            d, OracleSubpartitionStrategy.HASH, keys=[Column(d, "id")], count=2
        )
        with pytest.raises(UnsupportedFeatureError):
            sub.to_sql()

    def test_hash_composite_with_subpartition(self):
        """HASH top-level with HASH subpartitioning (HASH-HASH composite)."""
        d = _dialect()
        sub = OracleSubpartitionClause(
            d, OracleSubpartitionStrategy.HASH, keys=[Column(d, "region")], count=2
        )
        c = OraclePartitionByHash(d, [Column(d, "id")], partitions_count=4, subpartition_by=sub)
        sql, _ = c.to_sql()
        assert 'PARTITION BY HASH ("ID")' in sql
        assert 'SUBPARTITION BY HASH ("REGION") SUBPARTITIONS 2' in sql
        assert sql.endswith("PARTITIONS 4")

    def test_subpartition_by_rejects_non_clause(self):
        """subpartition_by must be an OracleSubpartitionClause."""
        d = _dialect()
        with pytest.raises(TypeError):
            OraclePartitionByRange(
                d,
                [Column(d, "id")],
                subpartition_by="not a clause",  # type: ignore[arg-type]
            )
