# tests/rhosocial/activerecord_oracle_test/feature/backend/construct/ddl/test_materialized_view_expressions.py
"""Tests for Oracle materialized view expressions.

Covers ``CREATE MATERIALIZED VIEW`` (REFRESH / QUERY REWRITE / BUILD
options), ``CREATE MATERIALIZED VIEW LOG`` (WITH ROWID / PRIMARY KEY) and
``DROP MATERIALIZED VIEW`` (PRESERVE TABLE), ``DBMS_MVIEW.REFRESH``,
plus capability switches,
identifier quoting, the ``IF NOT EXISTS`` / ``IF EXISTS`` version gate
(23ai) and the ``(9, 0, 0)`` version boundary.

Pure-construction tests: no database connection is required.
"""

import pytest

from rhosocial.activerecord.backend.dialect import UnsupportedFeatureError
from rhosocial.activerecord.backend.expression import (
    CreateMaterializedViewStatement,
    QueryStatement,
)
from rhosocial.activerecord.backend.expression.column_types.column import Column
from rhosocial.activerecord.backend.expression.objects import MaterializedView, Table
from rhosocial.activerecord.backend.expression.statements.ddl_view import (
    RefreshMaterializedViewStatement,
)
from rhosocial.activerecord.backend.impl.oracle.dialect import OracleDialect
from rhosocial.activerecord.backend.impl.oracle.expression import (
    MaterializedViewBuildMode,
    MaterializedViewRefreshMethod,
    MaterializedViewRefreshTrigger,
    OracleCreateMaterializedViewStatement,
    OracleCreateMaterializedViewLogStatement,
    OracleDropMaterializedViewStatement,
    OracleRefreshMaterializedViewStatement,
    OracleRefreshMethod,
)


@pytest.fixture
def dialect():
    return OracleDialect(version=(19, 0, 0))


def build_query(dialect):
    return QueryStatement(
        dialect,
        select=[Column(dialect, "id"), Column(dialect, "name")],
        from_=Table(dialect, "t"),
    )


class TestMaterializedViewCapabilities:
    def test_supports_materialized_view(self, dialect):
        assert dialect.supports_materialized_view() is True
        assert dialect.supports_materialized_view_log() is True
        assert dialect.supports_materialized_view_tablespace() is True


class TestCreateMaterializedViewExpression:
    def test_basic_create(self, dialect):
        expr = OracleCreateMaterializedViewStatement(
            dialect, view=MaterializedView(dialect, "mv"), query=build_query(dialect)
        )
        sql, params = expr.to_sql()
        assert sql.startswith('CREATE MATERIALIZED VIEW "MV"')
        assert sql.endswith('AS SELECT "ID", "NAME" FROM "T"')
        assert params == ()

    def test_full_options(self, dialect):
        expr = OracleCreateMaterializedViewStatement(
            dialect,
            view=MaterializedView(dialect, "mv"),
            query=build_query(dialect),
            column_aliases=["id", "name"],
            tablespace="ts_data",
            creation_mode=MaterializedViewBuildMode.IMMEDIATE,
            refresh_method=MaterializedViewRefreshMethod.FAST,
            refresh_trigger=MaterializedViewRefreshTrigger.ON_COMMIT,
            enable_query_rewrite=True,
        )
        sql, params = expr.to_sql()
        assert sql == (
            'CREATE MATERIALIZED VIEW "MV" ("ID", "NAME") TABLESPACE "TS_DATA" '
            "BUILD IMMEDIATE REFRESH FAST ON COMMIT ENABLE QUERY REWRITE "
            'AS SELECT "ID", "NAME" FROM "T"'
        )
        assert params == ()

    def test_refresh_complete_on_demand_disable_rewrite(self, dialect):
        expr = OracleCreateMaterializedViewStatement(
            dialect,
            view=MaterializedView(dialect, "mv"),
            query=build_query(dialect),
            refresh_method=MaterializedViewRefreshMethod.COMPLETE,
            refresh_trigger=MaterializedViewRefreshTrigger.ON_DEMAND,
            disable_query_rewrite=True,
        )
        sql, params = expr.to_sql()
        assert sql == (
            'CREATE MATERIALIZED VIEW "MV" REFRESH COMPLETE ON DEMAND '
            'DISABLE QUERY REWRITE AS SELECT "ID", "NAME" FROM "T"'
        )
        assert params == ()

    def test_refresh_force_and_build_deferred(self, dialect):
        expr = OracleCreateMaterializedViewStatement(
            dialect,
            view=MaterializedView(dialect, "mv"),
            query=build_query(dialect),
            refresh_method=MaterializedViewRefreshMethod.FORCE,
            creation_mode=MaterializedViewBuildMode.DEFERRED,
        )
        sql, params = expr.to_sql()
        assert sql == (
            'CREATE MATERIALIZED VIEW "MV" BUILD DEFERRED REFRESH FORCE '
            'AS SELECT "ID", "NAME" FROM "T"'
        )
        assert params == ()

    def test_core_create_materialized_view_expression(self, dialect):
        expr = CreateMaterializedViewStatement(
            dialect, view=MaterializedView(dialect, "mv"), query=build_query(dialect), no_data=True
        )
        sql, params = expr.to_sql()
        assert sql.startswith('CREATE MATERIALIZED VIEW "MV"')
        assert "BUILD DEFERRED" in sql
        assert sql.endswith('AS SELECT "ID", "NAME" FROM "T"')
        assert params == ()

    def test_identifier_upper_cased(self, dialect):
        expr = OracleCreateMaterializedViewStatement(
            dialect, view=MaterializedView(dialect, "Sales_MV"), query=build_query(dialect)
        )
        sql, params = expr.to_sql()
        assert sql.startswith('CREATE MATERIALIZED VIEW "SALES_MV"')
        assert params == ()

    def test_invalid_query_type_rejected(self, dialect):
        with pytest.raises(TypeError, match="query must be a BaseExpression"):
            OracleCreateMaterializedViewStatement(dialect, view=MaterializedView(dialect, "mv"), query="select")

    def test_empty_view_name_rejected(self, dialect):
        """The name is rejected by the object itself, which owns the slot."""
        with pytest.raises(ValueError, match="name must be a non-empty string"):
            OracleCreateMaterializedViewStatement(
                dialect, view=MaterializedView(dialect, "  "), query=build_query(dialect)
            )

    def test_view_object_required(self, dialect):
        with pytest.raises(TypeError, match="view must be a MaterializedView"):
            OracleCreateMaterializedViewStatement(
                dialect, view="mv", query=build_query(dialect)
            )

    def test_if_not_exists_pre_23ai_raises(self, dialect):
        expr = OracleCreateMaterializedViewStatement(
            dialect, view=MaterializedView(dialect, "mv"), query=build_query(dialect), if_not_exists=True
        )
        with pytest.raises(UnsupportedFeatureError, match="IF NOT EXISTS"):
            expr.to_sql()

    def test_if_not_exists_23ai(self):
        d23 = OracleDialect(version=(23, 0, 0))
        expr = OracleCreateMaterializedViewStatement(
            d23, view=MaterializedView(d23, "mv"), query=build_query(d23), if_not_exists=True
        )
        sql, params = expr.to_sql()
        assert sql.startswith('CREATE MATERIALIZED VIEW IF NOT EXISTS "MV"')
        assert params == ()

    def test_if_not_exists_19_28_ru(self):
        d1928 = OracleDialect(version=(19, 0, 0), version_full=(19, 28, 0, 0, 0))
        expr = OracleCreateMaterializedViewStatement(
            d1928,
            view=MaterializedView(d1928, "mv"),
            query=build_query(d1928),
            if_not_exists=True,
        )
        sql, params = expr.to_sql()
        assert sql.startswith('CREATE MATERIALIZED VIEW IF NOT EXISTS "MV"')
        assert params == ()


class TestCreateMaterializedViewLogExpression:
    def test_with_primary_key(self, dialect):
        expr = OracleCreateMaterializedViewLogStatement(
            dialect, table=Table(dialect, "orders"), with_primary_key=True
        )
        sql, params = expr.to_sql()
        assert sql == 'CREATE MATERIALIZED VIEW LOG ON "ORDERS" WITH PRIMARY KEY'
        assert params == ()

    def test_with_rowid(self, dialect):
        expr = OracleCreateMaterializedViewLogStatement(dialect, table=Table(dialect, "orders"), with_rowid=True)
        sql, params = expr.to_sql()
        assert sql == 'CREATE MATERIALIZED VIEW LOG ON "ORDERS" WITH ROWID'
        assert params == ()

    def test_with_both(self, dialect):
        expr = OracleCreateMaterializedViewLogStatement(
            dialect, table=Table(dialect, "orders"), with_rowid=True, with_primary_key=True
        )
        sql, params = expr.to_sql()
        assert sql == 'CREATE MATERIALIZED VIEW LOG ON "ORDERS" WITH ROWID, PRIMARY KEY'
        assert params == ()

    def test_with_clause_required(self, dialect):
        with pytest.raises(ValueError, match="requires WITH ROWID and/or WITH PRIMARY KEY"):
            OracleCreateMaterializedViewLogStatement(dialect, table=Table(dialect, "orders"))

    def test_empty_table_name_rejected(self, dialect):
        """The name is rejected by the object itself, which owns the slot."""
        with pytest.raises(ValueError, match="name must be a non-empty string"):
            OracleCreateMaterializedViewLogStatement(
                dialect, table=Table(dialect, "  "), with_rowid=True
            )

    def test_table_object_required(self, dialect):
        with pytest.raises(TypeError, match="table must be a Table"):
            OracleCreateMaterializedViewLogStatement(
                dialect, table="orders", with_rowid=True
            )


class TestDropMaterializedViewExpression:
    def test_basic_drop(self, dialect):
        expr = OracleDropMaterializedViewStatement(dialect, view=MaterializedView(dialect, "mv"))
        sql, params = expr.to_sql()
        assert sql == 'DROP MATERIALIZED VIEW "MV"'
        assert params == ()

    def test_preserve_table(self, dialect):
        expr = OracleDropMaterializedViewStatement(dialect, view=MaterializedView(dialect, "mv"), preserve_table=True)
        sql, params = expr.to_sql()
        assert sql == 'DROP MATERIALIZED VIEW "MV" PRESERVE TABLE'
        assert params == ()

    def test_if_exists_pre_23ai_raises(self, dialect):
        expr = OracleDropMaterializedViewStatement(dialect, view=MaterializedView(dialect, "mv"), if_exists=True)
        with pytest.raises(UnsupportedFeatureError, match="IF EXISTS"):
            expr.to_sql()

    def test_if_exists_23ai(self):
        d23 = OracleDialect(version=(23, 0, 0))
        expr = OracleDropMaterializedViewStatement(d23, view=MaterializedView(d23, "mv"), if_exists=True)
        sql, params = expr.to_sql()
        assert sql == 'DROP MATERIALIZED VIEW IF EXISTS "MV"'
        assert params == ()

    def test_if_exists_19_28_ru(self):
        d1928 = OracleDialect(version=(19, 0, 0), version_full=(19, 28, 0, 0, 0))
        expr = OracleDropMaterializedViewStatement(
            d1928, view=MaterializedView(d1928, "mv"), if_exists=True
        )
        sql, params = expr.to_sql()
        assert sql == 'DROP MATERIALIZED VIEW IF EXISTS "MV"'
        assert params == ()

    def test_empty_view_name_rejected(self, dialect):
        """The name is rejected by the object itself, which owns the slot."""
        with pytest.raises(ValueError, match="name must be a non-empty string"):
            OracleDropMaterializedViewStatement(
                dialect, view=MaterializedView(dialect, "  ")
            )


class TestMaterializedViewVersionBoundary:
    def test_create_below_9i_raises(self):
        d8 = OracleDialect(version=(8, 1, 0))
        expr = OracleCreateMaterializedViewStatement(
            d8, view=MaterializedView(d8, "mv"), query=build_query(d8)
        )
        with pytest.raises(UnsupportedFeatureError, match="CREATE MATERIALIZED VIEW"):
            expr.to_sql()

    def test_log_below_9i_raises(self):
        d8 = OracleDialect(version=(8, 1, 0))
        expr = OracleCreateMaterializedViewLogStatement(d8, table=Table(d8, "t"), with_rowid=True)
        with pytest.raises(UnsupportedFeatureError, match="MATERIALIZED VIEW LOG"):
            expr.to_sql()

    def test_drop_below_9i_raises(self):
        d8 = OracleDialect(version=(8, 1, 0))
        expr = OracleDropMaterializedViewStatement(d8, view=MaterializedView(d8, "mv"))
        with pytest.raises(UnsupportedFeatureError, match="DROP MATERIALIZED VIEW"):
            expr.to_sql()

    def test_at_9i_works(self):
        d9 = OracleDialect(version=(9, 0, 0))
        expr = OracleCreateMaterializedViewStatement(d9, view=MaterializedView(d9, "mv"), query=build_query(d9))
        assert expr.to_sql()[0].startswith('CREATE MATERIALIZED VIEW "MV"')


class TestRefreshMaterializedViewExpression:
    """``DBMS_MVIEW.REFRESH`` — Oracle has no REFRESH MATERIALIZED VIEW statement."""

    def test_minimal_block(self, dialect):
        expr = OracleRefreshMaterializedViewStatement(dialect, MaterializedView(dialect, "sales_summary"))
        sql, params = expr.to_sql()
        assert sql == "BEGIN DBMS_MVIEW.REFRESH('SALES_SUMMARY'); END;"
        assert params == ()

    def test_name_is_upper_cased(self, dialect):
        expr = OracleRefreshMaterializedViewStatement(dialect, MaterializedView(dialect, "Sales_Summary"))
        assert "'SALES_SUMMARY'" in expr.to_sql()[0]

    def test_single_quote_in_name_is_escaped(self, dialect):
        expr = OracleRefreshMaterializedViewStatement(dialect, MaterializedView(dialect, "o'brien_mv"))
        sql, _ = expr.to_sql()
        assert "'O''BRIEN_MV'" in sql

    def test_schema_qualified(self, dialect):
        """The owner rides on the view object the procedure's name is read from."""
        expr = OracleRefreshMaterializedViewStatement(
            dialect,
            MaterializedView(dialect, "sales_summary", schema_name="reporting"),
        )
        assert expr.to_sql()[0] == "BEGIN DBMS_MVIEW.REFRESH('REPORTING.SALES_SUMMARY'); END;"

    @pytest.mark.parametrize(
        "method,code",
        [
            (OracleRefreshMethod.FAST, "F"),
            (OracleRefreshMethod.COMPLETE, "C"),
            (OracleRefreshMethod.FORCE, "?"),
            (OracleRefreshMethod.PARTITION_CHANGE_TRACKING, "P"),
            (OracleRefreshMethod.ALWAYS, "A"),
        ],
    )
    def test_method_codes(self, dialect, method, code):
        """The procedure codes differ from the REFRESH FAST/COMPLETE DDL keywords."""
        expr = OracleRefreshMaterializedViewStatement(dialect, MaterializedView(dialect, "mv"), method=method)
        assert f"method => '{code}'" in expr.to_sql()[0]

    def test_boolean_options_use_named_notation(self, dialect):
        expr = OracleRefreshMaterializedViewStatement(
            dialect,
            MaterializedView(dialect, "mv"),
            atomic_refresh=False,
            out_of_place=True,
            nested=True,
            refresh_after_errors=True,
            push_deferred_rpc=False,
        )
        sql, _ = expr.to_sql()
        assert "atomic_refresh => FALSE" in sql
        assert "out_of_place => TRUE" in sql
        assert "nested => TRUE" in sql
        assert "refresh_after_errors => TRUE" in sql
        assert "push_deferred_rpc => FALSE" in sql

    def test_numeric_options(self, dialect):
        expr = OracleRefreshMaterializedViewStatement(
            dialect, MaterializedView(dialect, "mv"), parallelism=4, purge_option=2
        )
        sql, _ = expr.to_sql()
        assert "parallelism => 4" in sql
        assert "purge_option => 2" in sql

    def test_options_default_to_omitted(self, dialect):
        """Server defaults (atomic_refresh TRUE, purge_option 1) stay implicit."""
        sql, _ = OracleRefreshMaterializedViewStatement(dialect, MaterializedView(dialect, "mv")).to_sql()
        assert "atomic_refresh" not in sql
        assert "purge_option" not in sql
        assert "parallelism" not in sql

    def test_invalid_purge_option(self, dialect):
        with pytest.raises(ValueError, match="purge_option"):
            OracleRefreshMaterializedViewStatement(dialect, MaterializedView(dialect, "mv"), purge_option=5)

    def test_invalid_parallelism(self, dialect):
        with pytest.raises(ValueError, match="parallelism"):
            OracleRefreshMaterializedViewStatement(dialect, MaterializedView(dialect, "mv"), parallelism=-1)

    def test_empty_name_rejected(self, dialect):
        """The name is rejected by the object itself, which owns the slot."""
        with pytest.raises(ValueError, match="name must be a non-empty string"):
            OracleRefreshMaterializedViewStatement(
                dialect, MaterializedView(dialect, "  ")
            )

    def test_capability_probe_is_true_and_version_independent(self):
        """DBMS_MVIEW.REFRESH predates 9i, so no version gate applies."""
        assert OracleDialect(version=(19, 0, 0)).supports_refresh_materialized_view() is True
        assert OracleDialect(version=(8, 1, 0)).supports_refresh_materialized_view() is True

    def test_renders_without_adapted_dialect(self):
        """Unlike CREATE/DROP, refresh needs no server version."""
        d = OracleDialect(version=(19, 0, 0))
        sql, _ = OracleRefreshMaterializedViewStatement(d, MaterializedView(d, "mv")).to_sql()
        assert sql.startswith("BEGIN DBMS_MVIEW.REFRESH(")

    def test_generic_expression_routes_here(self, dialect):
        """The generic RefreshMaterializedViewStatement works on Oracle."""
        expr = RefreshMaterializedViewStatement(
            dialect=dialect, view=MaterializedView(dialect, "mv")
        )
        sql, params = expr.to_sql()
        assert sql == "BEGIN DBMS_MVIEW.REFRESH('MV'); END;"
        assert params == ()

    def test_generic_with_data_options_are_refused(self, dialect):
        """Oracle's DBMS_MVIEW.REFRESH always repopulates; neither spelling exists."""
        for kwargs in ({"with_data": True}, {"no_data": True}):
            expr = RefreshMaterializedViewStatement(
                dialect=dialect, view=MaterializedView(dialect, "mv"), **kwargs
            )
            with pytest.raises(UnsupportedFeatureError):
                expr.to_sql()
        # Neither parameter set is the only state that renders.
        expr = RefreshMaterializedViewStatement(
            dialect=dialect, view=MaterializedView(dialect, "mv")
        )
        assert "WITH NO DATA" not in expr.to_sql()[0]

    def test_generic_concurrent_is_rejected(self, dialect):
        expr = RefreshMaterializedViewStatement(
            dialect=dialect, view=MaterializedView(dialect, "mv"), concurrent=True
        )
        with pytest.raises(UnsupportedFeatureError) as exc:
            expr.to_sql()
        assert "CONCURRENTLY" in str(exc.value)
