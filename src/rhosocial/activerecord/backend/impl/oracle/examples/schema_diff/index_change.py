"""
Schema diff: detect index changes (drop one index, add another).

Builds a ``SchemaSnapshot`` before and after dropping an existing index and
creating a new one (via standalone ``DropIndexStatement`` /
``CreateIndexStatement``), then uses ``OracleSchemaDiffer`` to report the
added/removed indexes.

Supported versions: Oracle 12c+
"""
from rhosocial.activerecord.migration.manager import TableMigrationManager  # noqa: E402

# ============================================================
# SECTION: Setup (necessary for execution, reference only)
# ============================================================
import os
from rhosocial.activerecord.backend.impl.oracle.backend import OracleBackend
from rhosocial.activerecord.backend.impl.oracle.config import OracleConnectionConfig

if __name__ == "__main__":
    config = OracleConnectionConfig(
        host=os.getenv("ORACLE_HOST", "localhost"),
        port=int(os.getenv("ORACLE_PORT", "1521")),
        username=os.getenv("ORACLE_USER", "system"),
        password=os.getenv("ORACLE_PASSWORD", ""),
        service_name=os.getenv("ORACLE_SERVICE", "XEPDB1"),
    )
    backend = OracleBackend(connection_config=config)
    backend.connect()
    backend.introspect_and_adapt()
    dialect = backend.dialect

    # Clean up any leftover tables
    from rhosocial.activerecord.backend.expression.objects import Table  # noqa: E402
    from rhosocial.activerecord.backend.expression import (  # noqa: E402
        DropTableStatement, CreateTableStatement, ColumnDefinition,
        ColumnConstraint, ColumnPrimaryKeyConstraint, IndexDefinition,
    )
    from rhosocial.activerecord.backend.expression.types import (  # noqa: E402
        IntegerType, VarCharType,
    )

    expr = DropTableStatement(dialect, Table(dialect, "USERS"), if_exists=True)
    sql, params = expr.to_sql()
    backend.execute(sql, params)

    # Baseline table with a non-unique index on EMAIL
    expr = CreateTableStatement(
        dialect=dialect, table=Table(dialect, "USERS"), columns=[
            ColumnDefinition(dialect, "ID"[0], TableMigrationManager.integer_auto_increment_parts(dialect, IntegerType(dialect))[0],
                constraints=[
                    ColumnConstraint(dialect, branch=ColumnPrimaryKeyConstraint(dialect)),
                ], attributes=TableMigrationManager.integer_auto_increment_parts(dialect, IntegerType(dialect))[1]),
            ColumnDefinition(dialect, "EMAIL", VarCharType(length=255, dialect=dialect)),
        ],
        indexes=[IndexDefinition(dialect, "IDX_EMAIL", ["EMAIL"])],
    )
    sql, params = expr.to_sql()
    backend.execute(sql, params)

    # ============================================================
    # SECTION: Business Logic (the pattern to learn)
    # ============================================================
    from rhosocial.activerecord.backend.schema import (  # noqa: E402
        SyncSchemaSnapshotBuilder,
    )
    from rhosocial.activerecord.backend.impl.oracle.schema.differ import (  # noqa: E402
        OracleSchemaDiffer,
    )
    from rhosocial.activerecord.backend.expression.statements.ddl_index import (  # noqa: E402
        CreateIndexStatement, DropIndexStatement,
    )

    builder = SyncSchemaSnapshotBuilder(backend.introspector, dialect)
    snapshot_before = builder.build()

    # Drop the non-unique IDX_EMAIL and add a unique IDX_EMAIL_UNIQUE
    # via standalone DROP INDEX / CREATE INDEX statements.
    backend.execute(*DropIndexStatement(
        dialect, index_name="IDX_EMAIL", table_name="USERS"
    ).to_sql())
    backend.execute(*CreateIndexStatement(
        dialect, index_name="IDX_EMAIL_UNIQUE", table_name="USERS",
        columns=["EMAIL"], unique=True,
    ).to_sql())

    snapshot_after = builder.build()

    differ = OracleSchemaDiffer()
    diff = differ.compare(snapshot_before, snapshot_after)

    # ============================================================
    # SECTION: Execution (run the expression)
    # ============================================================
    print(f"Modified tables: {diff.modified_tables}")

    if "USERS" in diff.table_diffs:
        td = diff.table_diffs["USERS"]
        for idx in td.added_indexes:
            print(f"  Added index:   {idx.name} unique={idx.is_unique} columns={idx.columns}")
        for idx in td.removed_indexes:
            print(f"  Removed index: {idx.name} unique={idx.is_unique} columns={idx.columns}")

    # ============================================================
    # SECTION: Teardown (necessary for execution, reference only)
    # ============================================================
    expr = DropTableStatement(dialect, Table(dialect, "USERS"), if_exists=True)
    sql, params = expr.to_sql()
    backend.execute(sql, params)
    backend.disconnect()
