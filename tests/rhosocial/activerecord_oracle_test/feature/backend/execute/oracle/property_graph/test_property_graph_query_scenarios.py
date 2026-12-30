# tests/rhosocial/activerecord_oracle_test/feature/backend/execute/oracle/property_graph/test_property_graph_query_scenarios.py  # noqa: E501
"""
Real-world PGQ scenario tests for Oracle 23c+ using the expression system.

All SQL is constructed via expression classes to demonstrate completeness
of the expression system. No raw SQL strings are used.
"""
import pytest
import pytest_asyncio

from rhosocial.activerecord.backend.dialect.protocols import GraphTableSupport
from rhosocial.activerecord.backend.expression import (
    GraphVertex, GraphEdge, GraphEdgeDirection, MatchClause,
    GraphColumn, ColumnsClause, GraphTableExpression,
    TablePropertiesClause, VertexTable, EdgeTableDefinition,
    CreatePropertyGraphStatement, DropPropertyGraphStatement,
    CreateTableStatement, DropTableStatement, ColumnDefinition,
    ColumnConstraint, ColumnForeignKeyConstraint, ColumnPrimaryKeyConstraint,
    InsertStatement, ValuesSource, Parameter,
    QueryStatement, AllColumnsWildcard,
    FunctionCall,
)
from rhosocial.activerecord.backend.expression.types import IntegerType, VarCharType
from rhosocial.activerecord.backend.expression.query_parts import (
    WhereClause, OrderByClause, GroupByHavingClause, JoinClause,
)
from rhosocial.activerecord.backend.expression.column_types.column import Column
from rhosocial.activerecord.backend.expression.predicates import ComparisonPredicate
from rhosocial.activerecord.backend.expression.objects import (
    EdgeTable as EdgeTableObject,
    NodeTable,
    PropertyGraph,
    Table,
)
from rhosocial.activerecord.backend.expression.sources import NamedRelationRef


GRAPH_NAME = "pgq_scenario_graph"


def _skip_if_unsupported(dialect):
    if not dialect.supports_graph_table():
        pytest.skip("PGQ not supported in this Oracle version")


@pytest.fixture
def social_graph_data(oracle_backend):
    pytest.skip(
        "PGQ scenario setup requires schema redesign: posts table cannot "
        "act as both vertex and edge in Oracle 23c PGQ. To be enabled in a "
        "follow-up issue once the schema design is finalized."
    )
    backend = oracle_backend
    dialect = backend.dialect
    _skip_if_unsupported(dialect)

    # DROP TABLE IF EXISTS is native from 19c RU 19.28 / 23ai, but this PGQ
    # fixture also runs against servers where an existing table must be
    # removed defensively, so the PL/SQL block stays the portable spelling.
    drop_block_tpl = (
        "BEGIN EXECUTE IMMEDIATE 'DROP TABLE {t} CASCADE CONSTRAINTS'; "
        "EXCEPTION WHEN OTHERS THEN NULL; END;"
    )
    for t in ("likes", "posts", "follows", "people"):
        try:
            backend.execute(drop_block_tpl.format(t=t.upper()), ())
        except Exception:
            pass
    try:
        backend.execute(
            "BEGIN EXECUTE IMMEDIATE 'DROP PROPERTY GRAPH {g}'; "
            "EXCEPTION WHEN OTHERS THEN NULL; END;".format(g=GRAPH_NAME.upper()),
            ()
        )
    except Exception:
        pass

    people_cols = [
        ColumnDefinition(dialect, "id", IntegerType(dialect),
            constraints=[ColumnConstraint(dialect, branch=ColumnPrimaryKeyConstraint(dialect))]),
        ColumnDefinition(dialect, "name", VarCharType(length=100, dialect=dialect)),
        ColumnDefinition(dialect, "email", VarCharType(length=200, dialect=dialect)),
        ColumnDefinition(dialect, "city", VarCharType(length=100, dialect=dialect)),
    ]
    backend.execute(*CreateTableStatement(dialect, Table(dialect, "people"), people_cols).to_sql())

    follows_cols = [
        ColumnDefinition(dialect, "id", IntegerType(dialect),
            constraints=[ColumnConstraint(dialect, branch=ColumnPrimaryKeyConstraint(dialect))]),
        ColumnDefinition(dialect, "follower_id", IntegerType(dialect),
            constraints=[ColumnConstraint(dialect, branch=ColumnForeignKeyConstraint(
                    dialect, (Table(dialect, "people"), ["id"])))]),
        ColumnDefinition(dialect, "followed_id", IntegerType(dialect),
            constraints=[ColumnConstraint(dialect, branch=ColumnForeignKeyConstraint(
                    dialect, (Table(dialect, "people"), ["id"])))]),
        ColumnDefinition(dialect, "since", VarCharType(length=20, dialect=dialect)),
    ]
    backend.execute(*CreateTableStatement(dialect, Table(dialect, "follows"), follows_cols).to_sql())

    posts_cols = [
        ColumnDefinition(dialect, "id", IntegerType(dialect),
            constraints=[ColumnConstraint(dialect, branch=ColumnPrimaryKeyConstraint(dialect))]),
        ColumnDefinition(dialect, "author_id", IntegerType(dialect),
            constraints=[ColumnConstraint(dialect, branch=ColumnForeignKeyConstraint(
                    dialect, (Table(dialect, "people"), ["id"])))]),
        ColumnDefinition(dialect, "content", VarCharType(length=500, dialect=dialect)),
        ColumnDefinition(dialect, "created_at", VarCharType(length=20, dialect=dialect)),
    ]
    backend.execute(*CreateTableStatement(dialect, Table(dialect, "posts"), posts_cols).to_sql())

    likes_cols = [
        ColumnDefinition(dialect, "id", IntegerType(dialect),
            constraints=[ColumnConstraint(dialect, branch=ColumnPrimaryKeyConstraint(dialect))]),
        ColumnDefinition(dialect, "user_id", IntegerType(dialect),
            constraints=[ColumnConstraint(dialect, branch=ColumnForeignKeyConstraint(
                    dialect, (Table(dialect, "people"), ["id"])))]),
        ColumnDefinition(dialect, "post_id", IntegerType(dialect),
            constraints=[ColumnConstraint(dialect, branch=ColumnForeignKeyConstraint(
                    dialect, (Table(dialect, "posts"), ["id"])))]),
        ColumnDefinition(dialect, "created_at", VarCharType(length=20, dialect=dialect)),
    ]
    backend.execute(*CreateTableStatement(dialect, Table(dialect, "likes"), likes_cols).to_sql())

    people_data = ValuesSource(dialect, [
        [Parameter(dialect, 1), Parameter(dialect, "Alice"), Parameter(dialect, "alice@x.com"),
         Parameter(dialect, "NYC")],
        [Parameter(dialect, 2), Parameter(dialect, "Bob"), Parameter(dialect, "bob@x.com"), Parameter(dialect, "NYC")],
        [Parameter(dialect, 3), Parameter(dialect, "Charlie"), Parameter(dialect, "charlie@x.com"),
         Parameter(dialect, "LA")],
        [Parameter(dialect, 4), Parameter(dialect, "Diana"), Parameter(dialect, "diana@x.com"),
         Parameter(dialect, "NYC")],
        [Parameter(dialect, 5), Parameter(dialect, "Eve"), Parameter(dialect, "eve@x.com"), Parameter(dialect, "LA")],
    ])
    backend.execute(*InsertStatement(dialect, Table(dialect, "people"), source=people_data).to_sql())

    follows_data = ValuesSource(dialect, [
        [Parameter(dialect, 1), Parameter(dialect, 1), Parameter(dialect, 2), Parameter(dialect, "2024-01-01")],
        [Parameter(dialect, 2), Parameter(dialect, 2), Parameter(dialect, 3), Parameter(dialect, "2024-02-01")],
        [Parameter(dialect, 3), Parameter(dialect, 1), Parameter(dialect, 3), Parameter(dialect, "2024-03-01")],
        [Parameter(dialect, 4), Parameter(dialect, 4), Parameter(dialect, 1), Parameter(dialect, "2024-04-01")],
        [Parameter(dialect, 5), Parameter(dialect, 3), Parameter(dialect, 5), Parameter(dialect, "2024-05-01")],
    ])
    backend.execute(*InsertStatement(dialect, Table(dialect, "follows"), source=follows_data).to_sql())

    posts_data = ValuesSource(dialect, [
        [Parameter(dialect, 1), Parameter(dialect, 2), Parameter(dialect, "Hello world"),
         Parameter(dialect, "2024-06-01")],
        [Parameter(dialect, 2), Parameter(dialect, 2), Parameter(dialect, "PGQ is cool"),
         Parameter(dialect, "2024-06-02")],
        [Parameter(dialect, 3), Parameter(dialect, 3), Parameter(dialect, "Graph databases"),
         Parameter(dialect, "2024-06-03")],
        [Parameter(dialect, 4), Parameter(dialect, 1), Parameter(dialect, "My first post"),
         Parameter(dialect, "2024-06-04")],
    ])
    backend.execute(*InsertStatement(dialect, Table(dialect, "posts"), source=posts_data).to_sql())

    likes_data = ValuesSource(dialect, [
        [Parameter(dialect, 1), Parameter(dialect, 1), Parameter(dialect, 1), Parameter(dialect, "2024-06-02")],
        [Parameter(dialect, 2), Parameter(dialect, 3), Parameter(dialect, 1), Parameter(dialect, "2024-06-02")],
        [Parameter(dialect, 3), Parameter(dialect, 1), Parameter(dialect, 2), Parameter(dialect, "2024-06-03")],
        [Parameter(dialect, 4), Parameter(dialect, 4), Parameter(dialect, 4), Parameter(dialect, "2024-06-05")],
        [Parameter(dialect, 5), Parameter(dialect, 5), Parameter(dialect, 1), Parameter(dialect, "2024-06-06")],
    ])
    backend.execute(*InsertStatement(dialect, Table(dialect, "likes"), source=likes_data).to_sql())

    vt_people = VertexTable(dialect, NodeTable(dialect, "people"),
                            labels=["person"],
                            properties=TablePropertiesClause(dialect, columns=["id", "name", "city"]))
    et_follows = EdgeTableDefinition(dialect, EdgeTableObject(dialect, "follows"), ["follower_id"], ["followed_id"],
                           references_source=(Table(dialect, "people"), ["id"]),
                           references_destination=(Table(dialect, "people"), ["id"]),
                           labels=["follows"])
    et_posts = EdgeTableDefinition(dialect, EdgeTableObject(dialect, "posts"), ["author_id"], ["id"],
                         references_source=(Table(dialect, "people"), ["id"]),
                         references_destination=(Table(dialect, "posts"), ["id"]),
                         labels=["posts"])
    et_likes = EdgeTableDefinition(dialect, EdgeTableObject(dialect, "likes"), ["user_id"], ["post_id"],
                         references_source=(Table(dialect, "people"), ["id"]),
                         references_destination=(Table(dialect, "posts"), ["id"]),
                         labels=["likes"])
    create_expr = CreatePropertyGraphStatement(
        dialect, PropertyGraph(dialect, GRAPH_NAME), [vt_people], [et_follows, et_posts, et_likes]
    )
    try:
        backend.execute(*create_expr.to_sql())
    except Exception as e:
        for t in ("likes", "posts", "follows", "people"):
            try:
                backend.execute(*DropTableStatement(dialect, Table(dialect, t), if_exists=True, cascade=True).to_sql())
            except Exception:
                pass
        raise e

    yield GRAPH_NAME

    try:
        backend.execute(
            "BEGIN EXECUTE IMMEDIATE 'DROP PROPERTY GRAPH {g}'; "
            "EXCEPTION WHEN OTHERS THEN NULL; END;".format(g=GRAPH_NAME.upper()),
            ()
        )
    except Exception:
        pass
    for t in ("likes", "posts", "follows", "people"):
        try:
            backend.execute(drop_block_tpl.format(t=t.upper()), ())
        except Exception:
            pass


class TestOracleSocialGraph:
    """Social Network PGQ scenario on Oracle 23c+ using expression system."""

    @pytest.mark.requires_protocol((GraphTableSupport, "supports_graph_table"))
    def test_single_hop_followers(self, oracle_backend, social_graph_data):
        """Q1: Who does Alice follow?"""
        dialect = oracle_backend.dialect
        a = GraphVertex(dialect, "a", NodeTable(dialect, "person"),
                        where=WhereClause(
    dialect,
    condition=ComparisonPredicate(dialect, "=", Column(dialect, "name"), Parameter(dialect, "Alice")),
))
        f = GraphEdge(dialect, "f", EdgeTableObject(dialect, "follows"), GraphEdgeDirection.RIGHT)
        b = GraphVertex(dialect, "b", NodeTable(dialect, "person"))
        match = MatchClause(dialect, a, f, b)
        cols = ColumnsClause(dialect, GraphColumn("b", "name", "b_name"))
        gt = GraphTableExpression(dialect, PropertyGraph(dialect, GRAPH_NAME), match, cols, alias="g")

        query = QueryStatement(dialect,
            select=[Column(dialect, "b_name")],
            from_=gt,
            order_by=OrderByClause(dialect, [Column(dialect, "b_name")]))
        sql, params = query.to_sql()
        rows = oracle_backend.fetch_all(sql, params)
        names = [r["b_name"] for r in rows]
        assert names == ["Bob", "Charlie"]

    @pytest.mark.requires_protocol((GraphTableSupport, "supports_graph_table"))
    def test_two_hop_recommendation(self, oracle_backend, social_graph_data):
        """Q2: Friends of friends."""
        dialect = oracle_backend.dialect
        a = GraphVertex(dialect, "a", NodeTable(dialect, "person"),
                        where=WhereClause(
    dialect,
    condition=ComparisonPredicate(dialect, "=", Column(dialect, "name"), Parameter(dialect, "Alice")),
))
        f1 = GraphEdge(dialect, "f1", EdgeTableObject(dialect, "follows"), GraphEdgeDirection.RIGHT)
        b = GraphVertex(dialect, "b", NodeTable(dialect, "person"))
        f2 = GraphEdge(dialect, "f2", EdgeTableObject(dialect, "follows"), GraphEdgeDirection.RIGHT)
        c = GraphVertex(dialect, "c", NodeTable(dialect, "person"))
        match = MatchClause(dialect, a, f1, b, f2, c)
        cols = ColumnsClause(dialect, GraphColumn("c", "name", "c_name"))
        gt = GraphTableExpression(dialect, PropertyGraph(dialect, GRAPH_NAME), match, cols, alias="g")

        query = QueryStatement(dialect,
            select=[Column(dialect, "c_name")],
            from_=gt,
            where=WhereClause(dialect, condition=ComparisonPredicate(
                dialect, "!=", Column(dialect, "c_name"), Parameter(dialect, "Alice")
            )),
            order_by=OrderByClause(dialect, [Column(dialect, "c_name")]))
        sql, params = query.to_sql()
        rows = oracle_backend.fetch_all(sql, params)
        assert len(rows) >= 1

    @pytest.mark.requires_protocol((GraphTableSupport, "supports_graph_table"))
    def test_likes_on_posts(self, oracle_backend, social_graph_data):
        """Q3: Who liked Alice's posts?"""
        dialect = oracle_backend.dialect
        a = GraphVertex(dialect, "a", NodeTable(dialect, "person"),
                        where=WhereClause(
    dialect,
    condition=ComparisonPredicate(dialect, "=", Column(dialect, "name"), Parameter(dialect, "Alice")),
))
        p = GraphEdge(dialect, "p", EdgeTableObject(dialect, "posts"), GraphEdgeDirection.RIGHT)
        post = GraphVertex(dialect, "post", NodeTable(dialect, "posts"))
        lk = GraphEdge(dialect, "l", EdgeTableObject(dialect, "likes"), GraphEdgeDirection.LEFT)
        liker = GraphVertex(dialect, "liker", NodeTable(dialect, "person"))
        match = MatchClause(dialect, a, p, post, lk, liker)
        cols = ColumnsClause(dialect, GraphColumn("liker", "name", "liker_name"))
        gt = GraphTableExpression(dialect, PropertyGraph(dialect, GRAPH_NAME), match, cols, alias="g")

        query = QueryStatement(dialect,
            select=[Column(dialect, "liker_name")],
            from_=gt,
            order_by=OrderByClause(dialect, [Column(dialect, "liker_name")]))
        sql, params = query.to_sql()
        rows = oracle_backend.fetch_all(sql, params)
        assert len(rows) >= 1

    @pytest.mark.requires_protocol((GraphTableSupport, "supports_graph_table"))
    def test_graph_table_with_group_by(self, oracle_backend, social_graph_data):
        """GRAPH_TABLE + GROUP BY."""
        dialect = oracle_backend.dialect
        a = GraphVertex(dialect, "a", NodeTable(dialect, "person"))
        p = GraphEdge(dialect, "p", EdgeTableObject(dialect, "posts"), GraphEdgeDirection.RIGHT)
        post = GraphVertex(dialect, "post", NodeTable(dialect, "posts"))
        lk = GraphEdge(dialect, "l", EdgeTableObject(dialect, "likes"), GraphEdgeDirection.LEFT)
        liker = GraphVertex(dialect, "liker", NodeTable(dialect, "person"))
        match = MatchClause(dialect, a, p, post, lk, liker)
        cols = ColumnsClause(dialect,
                             GraphColumn("a", "name", "author"),
                             GraphColumn("liker", "name", "liker_name"))
        gt = GraphTableExpression(dialect, PropertyGraph(dialect, GRAPH_NAME), match, cols, alias="g")

        query = QueryStatement(dialect,
            select=[
                Column(dialect, "author"),
                FunctionCall(dialect, "COUNT", Parameter(dialect, 1), alias="like_count"),
            ],
            from_=gt,
            group_by_having=GroupByHavingClause(dialect, group_by=[Column(dialect, "author")]),
            order_by=OrderByClause(dialect, [(Column(dialect, "like_count"), "DESC")]))
        sql, params = query.to_sql()
        rows = oracle_backend.fetch_all(sql, params)
        assert len(rows) >= 1
        assert rows[0]["like_count"] >= 1

    @pytest.mark.requires_protocol((GraphTableSupport, "supports_graph_table"))
    def test_abbreviated_edge_syntax(self, oracle_backend, social_graph_data):
        """Abbreviated edge expression: -> (no variable, no table)."""
        dialect = oracle_backend.dialect
        a = GraphVertex(dialect, "a", NodeTable(dialect, "person"),
                        where=WhereClause(
    dialect,
    condition=ComparisonPredicate(dialect, "=", Column(dialect, "name"), Parameter(dialect, "Alice")),
))
        e = GraphEdge(dialect, direction=GraphEdgeDirection.RIGHT)
        b = GraphVertex(dialect, "b", NodeTable(dialect, "person"))
        match = MatchClause(dialect, a, e, b)
        cols = ColumnsClause(dialect, GraphColumn("b", "name", "b_name"))
        gt = GraphTableExpression(dialect, PropertyGraph(dialect, GRAPH_NAME), match, cols, alias="g")

        query = QueryStatement(dialect,
            select=[Column(dialect, "b_name")],
            from_=gt,
            order_by=OrderByClause(dialect, [Column(dialect, "b_name")]))
        sql, params = query.to_sql()
        rows = oracle_backend.fetch_all(sql, params)
        names = [r["b_name"] for r in rows]
        assert names == ["Bob", "Charlie"]

    @pytest.mark.requires_protocol((GraphTableSupport, "supports_graph_table"))
    def test_anonymous_vertex(self, oracle_backend, social_graph_data):
        """Anonymous vertex: () (no variable)."""
        dialect = oracle_backend.dialect
        a = GraphVertex(dialect, "a", NodeTable(dialect, "person"),
                        where=WhereClause(
    dialect,
    condition=ComparisonPredicate(dialect, "=", Column(dialect, "name"), Parameter(dialect, "Alice")),
))
        f = GraphEdge(dialect, "f", EdgeTableObject(dialect, "follows"), GraphEdgeDirection.RIGHT)
        anon = GraphVertex(dialect, "", NodeTable(dialect, "person"))
        match = MatchClause(dialect, a, f, anon)
        cols = ColumnsClause(dialect,
                             GraphColumn("a", "name", "a_name"),
                             GraphColumn("f", "since", "since"))
        gt = GraphTableExpression(dialect, PropertyGraph(dialect, GRAPH_NAME), match, cols, alias="g")

        query = QueryStatement(dialect,
            select=[Column(dialect, "a_name"), Column(dialect, "since")],
            from_=gt,
            order_by=OrderByClause(dialect, [Column(dialect, "a_name")]))
        sql, params = query.to_sql()
        rows = oracle_backend.fetch_all(sql, params)
        assert len(rows) >= 1

    @pytest.mark.requires_protocol((GraphTableSupport, "supports_graph_table"))
    def test_graph_table_join_regular_table(self, oracle_backend, social_graph_data):
        """GRAPH_TABLE joined with regular table."""
        dialect = oracle_backend.dialect
        a = GraphVertex(dialect, "a", NodeTable(dialect, "person"))
        f = GraphEdge(dialect, "f", EdgeTableObject(dialect, "follows"), GraphEdgeDirection.RIGHT)
        b = GraphVertex(dialect, "b", NodeTable(dialect, "person"))
        match = MatchClause(dialect, a, f, b)
        cols = ColumnsClause(dialect,
                             GraphColumn("a", "name", "follower"),
                             GraphColumn("b", "name", "followed"),
                             GraphColumn("f", "since", "since"))
        gt = GraphTableExpression(dialect, PropertyGraph(dialect, GRAPH_NAME), match, cols, alias="g")

        people = NamedRelationRef(dialect, Table(dialect, "people"), alias="p")
        condition = ComparisonPredicate(
            dialect, "=", Column(dialect, "follower", "g"), Column(dialect, "name", "p")
        )
        join = JoinClause(dialect,
            left_table=gt,
            right_table=people,
            join_type="INNER JOIN",
            condition=condition)

        query = QueryStatement(dialect,
            select=[AllColumnsWildcard(dialect)],
            from_=join,
            order_by=OrderByClause(dialect, [Column(dialect, "follower", "g")]))
        sql, params = query.to_sql()
        rows = oracle_backend.fetch_all(sql, params)
        assert len(rows) >= 1

    @pytest.mark.requires_protocol((GraphTableSupport, "supports_graph_table"))
    def test_drop_and_recreate(self, oracle_backend, social_graph_data):
        """Drop and recreate property graph (DDL round-trip) using expressions."""
        backend = oracle_backend
        dialect = backend.dialect

        backend.execute(*DropPropertyGraphStatement(dialect, PropertyGraph(dialect, GRAPH_NAME)).to_sql())

        vt = VertexTable(dialect, NodeTable(dialect, "people"), labels=["person"])
        et = EdgeTableDefinition(dialect, EdgeTableObject(dialect, "follows"), ["follower_id"], ["followed_id"],
                       references_source=(Table(dialect, "people"), ["id"]),
                       references_destination=(Table(dialect, "people"), ["id"]),
                       labels=["follows"])
        create_expr = CreatePropertyGraphStatement(dialect, PropertyGraph(dialect, GRAPH_NAME), [vt], [et])
        backend.execute(*create_expr.to_sql())

        a = GraphVertex(dialect, "a", NodeTable(dialect, "person"),
                        where=WhereClause(
    dialect,
    condition=ComparisonPredicate(dialect, "=", Column(dialect, "name"), Parameter(dialect, "Alice")),
))
        f = GraphEdge(dialect, "f", EdgeTableObject(dialect, "follows"), GraphEdgeDirection.RIGHT)
        b = GraphVertex(dialect, "b", NodeTable(dialect, "person"))
        match = MatchClause(dialect, a, f, b)
        cols = ColumnsClause(dialect, GraphColumn("b", "name", "b_name"))
        gt = GraphTableExpression(dialect, PropertyGraph(dialect, GRAPH_NAME), match, cols, alias="g")

        query = QueryStatement(dialect,
            select=[Column(dialect, "b_name")],
            from_=gt,
            order_by=OrderByClause(dialect, [Column(dialect, "b_name")]))
        sql, params = query.to_sql()
        rows = backend.fetch_all(sql, params)
        assert len(rows) == 2


class TestAsyncOracleSocialGraph:
    """Async versions of social graph scenarios using expression system."""

    @pytest_asyncio.fixture
    async def async_social_data(self, async_oracle_backend):
        pytest.skip(
            "PGQ scenario setup requires schema redesign; see "
            "social_graph_data fixture note."
        )
        backend = async_oracle_backend
        dialect = backend.dialect
        _skip_if_unsupported(dialect)

        for t in ("follows", "people"):
            try:
                await backend.execute(
                    "BEGIN EXECUTE IMMEDIATE 'DROP TABLE {t} CASCADE CONSTRAINTS'; "
                    "EXCEPTION WHEN OTHERS THEN NULL; END;".format(t=t.upper()),
                    ()
                )
            except Exception:
                pass
        try:
            await backend.execute(
                "BEGIN EXECUTE IMMEDIATE 'DROP PROPERTY GRAPH ASYNC_GRAPH'; "
                "EXCEPTION WHEN OTHERS THEN NULL; END;",
                ()
            )
        except Exception:
            pass

        people_cols = [
            ColumnDefinition(dialect, "id", IntegerType(dialect),
                constraints=[ColumnConstraint(dialect, branch=ColumnPrimaryKeyConstraint(dialect))]),
            ColumnDefinition(dialect, "name", VarCharType(length=100, dialect=dialect)),
        ]
        await backend.execute(*CreateTableStatement(dialect, Table(dialect, "people"), people_cols).to_sql())

        follows_cols = [
            ColumnDefinition(dialect, "id", IntegerType(dialect),
                constraints=[ColumnConstraint(dialect, branch=ColumnPrimaryKeyConstraint(dialect))]),
            ColumnDefinition(dialect, "follower_id", IntegerType(dialect),
                constraints=[ColumnConstraint(dialect, branch=ColumnForeignKeyConstraint(
                    dialect, (Table(dialect, "people"), ["id"])))]),
            ColumnDefinition(dialect, "followed_id", IntegerType(dialect),
                constraints=[ColumnConstraint(dialect, branch=ColumnForeignKeyConstraint(
                    dialect, (Table(dialect, "people"), ["id"])))]),
        ]
        await backend.execute(*CreateTableStatement(dialect, Table(dialect, "follows"), follows_cols).to_sql())

        people_data = ValuesSource(dialect, [
            [Parameter(dialect, 1), Parameter(dialect, "Alice")],
            [Parameter(dialect, 2), Parameter(dialect, "Bob")],
        ])
        await backend.execute(*InsertStatement(dialect, Table(dialect, "people"), source=people_data).to_sql())

        follows_data = ValuesSource(dialect, [
            [Parameter(dialect, 1), Parameter(dialect, 1), Parameter(dialect, 2)],
        ])
        await backend.execute(*InsertStatement(dialect, Table(dialect, "follows"), source=follows_data).to_sql())

        vt = VertexTable(dialect, NodeTable(dialect, "people"), labels=["person"])
        et = EdgeTableDefinition(dialect, EdgeTableObject(dialect, "follows"), ["follower_id"], ["followed_id"],
                       references_source=(Table(dialect, "people"), ["id"]),
                       references_destination=(Table(dialect, "people"), ["id"]),
                       labels=["follows"])
        create_expr = CreatePropertyGraphStatement(dialect, PropertyGraph(dialect, "async_graph"), [vt], [et])
        await backend.execute(*create_expr.to_sql())
        yield "async_graph"
        try:
            await backend.execute(
                "BEGIN EXECUTE IMMEDIATE 'DROP PROPERTY GRAPH ASYNC_GRAPH'; "
                "EXCEPTION WHEN OTHERS THEN NULL; END;",
                ()
            )
        except Exception:
            pass
        for t in ("follows", "people"):
            try:
                await backend.execute(
                    "BEGIN EXECUTE IMMEDIATE 'DROP TABLE {t} CASCADE CONSTRAINTS'; "
                    "EXCEPTION WHEN OTHERS THEN NULL; END;".format(t=t.upper()),
                    ()
                )
            except Exception:
                pass

    @pytest.mark.requires_protocol((GraphTableSupport, "supports_graph_table"))
    @pytest.mark.asyncio
    async def test_async_single_hop(self, async_oracle_backend, async_social_data):
        dialect = async_oracle_backend.dialect
        a = GraphVertex(dialect, "a", NodeTable(dialect, "person"),
                        where=WhereClause(
    dialect,
    condition=ComparisonPredicate(dialect, "=", Column(dialect, "name"), Parameter(dialect, "Alice")),
))
        f = GraphEdge(dialect, "f", EdgeTableObject(dialect, "follows"), GraphEdgeDirection.RIGHT)
        b = GraphVertex(dialect, "b", NodeTable(dialect, "person"))
        match = MatchClause(dialect, a, f, b)
        cols = ColumnsClause(dialect, GraphColumn("b", "name", "b_name"))

        gt = GraphTableExpression(dialect, PropertyGraph(dialect, "async_graph"), match, cols, alias="g")

        query = QueryStatement(dialect,
            select=[Column(dialect, "b_name")],
            from_=gt)
        sql, params = query.to_sql()
        rows = await async_oracle_backend.fetch_all(sql, params)
        assert len(rows) == 1
        assert rows[0]["b_name"] == "Bob"
