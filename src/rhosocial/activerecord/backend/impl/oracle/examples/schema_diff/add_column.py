"""
Schema diff: detect an added column.

Oracle ``ALTER TABLE ADD`` always appends columns at the end of the table;
there is no ``AFTER`` clause. The ``OracleSchemaDiffer`` reports the new
column as added.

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
        ColumnConstraint, ColumnPrimaryKeyConstraint,
    )
    from rhosocial.activerecord.backend.expression.types import (  # noqa: E402
        IntegerType, VarCharType,
    )

    expr = DropTableStatement(dialect, Table(dialect, "USERS"), if_exists=True)
    sql, params = expr.to_sql()
    backend.execute(sql, params)

    # Baseline table: ID, NAME, EMAIL
    expr = CreateTableStatement(
        dialect=dialect, table=Table(dialect, "USERS"), columns=[
            ColumnDefinition(dialect, "ID"[0], TableMigrationManager.integer_auto_increment_parts(dialect, IntegerType(dialect))[0],
                constraints=[
                    ColumnConstraint(dialect, branch=ColumnPrimaryKeyConstraint(dialect)),
                ], attributes=TableMigrationManager.integer_auto_increment_parts(dialect, IntegerType(dialect))[1]),
            ColumnDefinition(dialect, "NAME", VarCharType(length=100, dialect=dialect)),
            ColumnDefinition(dialect, "EMAIL", VarCharType(length=255, dialect=dialect)),
        ]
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
    from rhosocial.activerecord.backend.expression.statements.ddl_alter import (  # noqa: E402
        AlterTableStatement, AddColumn,
    )

    builder = SyncSchemaSnapshotBuilder(backend.introspector, dialect)
    snapshot_before = builder.build()

    # Add `AGE` column. Oracle appends at the end (no AFTER support).
    add_col = AddColumn(dialect, ColumnDefinition(dialect, "AGE", IntegerType(dialect)))
    alter_expr = AlterTableStatement(dialect, Table(dialect, "USERS"), add_col)
    sql, params = alter_expr.to_sql()
    backend.execute(sql, params)

    snapshot_after = builder.build()

    differ = OracleSchemaDiffer()
    diff = differ.compare(snapshot_before, snapshot_after)

    # ============================================================
    # SECTION: Execution (run the expression)
    # ============================================================
    print(f"Modified tables: {diff.modified_tables}")

    if "USERS" in diff.table_diffs:
        td = diff.table_diffs["USERS"]
        for cd in td.column_diffs:
            kind = "added" if cd.is_added else "modified" if cd.is_modified else "removed"
            old_pos = cd.old.ordinal_position if cd.old else "-"
            new_pos = cd.new.ordinal_position if cd.new else "-"
            print(f"  Column '{cd.column_name}': {kind} (ordinal: {old_pos}->{new_pos})")

    # ============================================================
    # SECTION: Teardown (necessary for execution, reference only)
    # ============================================================
    expr = DropTableStatement(dialect, Table(dialect, "USERS"), if_exists=True)
    sql, params = expr.to_sql()
    backend.execute(sql, params)
    backend.disconnect()
