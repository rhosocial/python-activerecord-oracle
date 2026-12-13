# Command-Line Interface

The Oracle backend ships a command-line interface with nine subcommands: four that
talk to Oracle directly (`info`, `query`, `introspect`, `status`) and five that wrap
the core library's named features (`named-expression`, `named-procedure`,
`named-procedure-graph`, `named-connection`, `named-migration`).

## Invocation

Installing the package registers the `rhosocial-activerecord-oracle` script declared
in `pyproject.toml` under `[project.scripts]`. The same entry point can be run as a
module:

```bash
pip install rhosocial-activerecord-oracle

rhosocial-activerecord-oracle <command> [options]
python -m rhosocial.activerecord.backend.impl.oracle <command> [options]
```

Running with no command prints the list of commands and exits 1.

| Command | Purpose | Needs a connection |
|---------|---------|--------------------|
| `info` | Environment, version and capability report | No — connects only when a connection is named |
| `query` | Execute SQL and print the result | Yes |
| `introspect` | Read the data dictionary | Yes |
| `status` | Server configuration and state | Yes |
| `named-expression` | Run a Python-defined named expression | Yes |
| `named-procedure` | Run a Python-defined named procedure | Yes |
| `named-procedure-graph` | Run a graph of named procedures | Yes |
| `named-connection` | List, show or describe a named connection | No |
| `named-migration` | Apply or roll back a named migration | Yes |

## Common connection arguments

The following group comes from `add_connection_args` and is attached to every
subcommand that opens a database — `info`, `query`, `introspect`, `status` and the
four connection-backed `named-*` commands. `named-connection` takes none of them: it
reads Python modules and never connects.

| Argument | Environment variable | Default | Description |
|----------|----------------------|---------|-------------|
| `--host` | `ORACLE_HOST` | `localhost` | Database host |
| `--port` | `ORACLE_PORT` | `1521` | Database port |
| `--service` / `--database` | `ORACLE_SERVICE` | `ORCL` | Oracle service name; `--database` is an alias |
| `--user` | `ORACLE_USER` | `system` | Database user |
| `--password` | `ORACLE_PASSWORD` | empty | Database password |
| `--ssl` | — | `auto` | SSL mode: `auto`, `require`, `verify-ca`, `verify-full`, `disabled` |
| `--mode` | — | `thin` | Oracle client mode: `thin` or `thick` |
| `--async` | — | off | Drive the asynchronous backend |
| `--named-connection QUALIFIED_NAME` | — | — | Resolve the connection from a Python module |
| `--conn-param KEY=VALUE` | — | — | Override a named connection parameter; repeatable |

`--ssl` is fixed at `auto` unless the flag is given; it is not read from an
environment variable. `--mode` likewise defaults to `thin`.

Resolution order follows `resolve_connection_config_from_args`:

1. `--named-connection`, plus any `--conn-param` overrides;
2. explicit connection flags (`--host`, `--port`, `--service`, `--user`, `--password`);
3. the defaults above.

The defaults matter for `info`: a bare invocation leaves every field at its
placeholder, so the command reports without connecting. Naming any of them, or
setting the matching `ORACLE_*` variable, is what makes `info` connect.

## info — environment and capability report

```bash
python -m rhosocial.activerecord.backend.impl.oracle info
python -m rhosocial.activerecord.backend.impl.oracle info --version 19.0.0
python -m rhosocial.activerecord.backend.impl.oracle info -v
python -m rhosocial.activerecord.backend.impl.oracle info -vv
python -m rhosocial.activerecord.backend.impl.oracle info -o json
```

`info` builds the dialect class and, without a named connection, reports the
capability surface offline. With a connection it adapts to that server's release,
then reads the server version and `V$PARAMETER` values through the existing status
introspector.

Specific options:

| Option | Description |
|--------|-------------|
| `-o`, `--output {table,json}` | `table` (default) or `json`; CSV and TSV are not offered |
| `--version VERSION` | Release to simulate, e.g. `19.0.0`; without it no release is assumed offline |
| `-v`, `--verbose` | Count; `-v` for per-group detail, `-vv` for per-member detail |
| `--rich-ascii` | ASCII characters for table borders |

`--async` is accepted by the parser, but `info` reads a named connection through the
synchronous backend. How to read the capability panel, its provenance words
(`reuse`, `override`, `proprietary`) and the `-vv` diagnostic view are described in
[Command Line: Inspecting Dialect Support](../cli.md).

## query — execute SQL

The statement can be the positional `sql` argument, read from `-f FILE`, or read
from stdin when neither is given and stdin is not a terminal.

```bash
python -m rhosocial.activerecord.backend.impl.oracle query \
  --host localhost --service XEPDB1 --user system --password secret \
  "SELECT * FROM users"

python -m rhosocial.activerecord.backend.impl.oracle query \
  --named-connection myapp.connections.prod_db "SELECT 1 FROM DUAL"

python -m rhosocial.activerecord.backend.impl.oracle query \
  --service XEPDB1 -f query.sql
```

Specific options:

| Option | Description |
|--------|-------------|
| `-f`, `--file FILE` | Read SQL from a file |
| `--log-level LEVEL` | Logging level, default `INFO` |
| `-o`, `--output {table,json,csv,tsv}` | Output format, default `table` |
| `--async` | Execute through `AsyncOracleBackend` |
| `--rich-ascii` | ASCII characters for table borders |

The positional SQL is optional; a run with no SQL, no file and no piped stdin exits
with an error.

## introspect — read the data dictionary

```bash
python -m rhosocial.activerecord.backend.impl.oracle introspect tables \
  --service XEPDB1 --user system --password secret
python -m rhosocial.activerecord.backend.impl.oracle introspect columns orders -o json
python -m rhosocial.activerecord.backend.impl.oracle introspect packages
```

The first positional is the type; the optional second is `NAME`, whose meaning
depends on the type. The backend offers twenty-three types, in the order `--help`
prints them:

| Type | `NAME` | Notes |
|------|--------|-------|
| `tables` | none | Base tables in the schema |
| `views` | optional (view) | List views, or describe one with its columns |
| `columns` | required (table) | Columns of one table |
| `indexes` | required (table) | Indexes of one table, including the primary key |
| `foreign-keys` | required (table) | Foreign keys of one table |
| `constraints` | required (table) | Full constraint declarations for one table |
| `triggers` | optional (table) | Triggers on one table, or every trigger in the schema |
| `partitions` | required (table) | Partitions of one table: strategy, bounds, tablespace |
| `sequences` | optional (sequence) | Sequences of the connecting user |
| `synonyms` | optional (synonym) | Private synonyms of the connecting user |
| `packages` | none | PL/SQL package specifications with compile status |
| `procedures` | optional (procedure) | Standalone procedures |
| `functions` | optional (function) | Standalone functions |
| `types` | optional (type) | Named object types, nested tables and VARRAYs |
| `unused-indexes` | none | Operational reading; gated off (exit 2) |
| `table-stats` | none | Operational reading; gated off (exit 2) |
| `runtime` | none | Operational reading; gated off (exit 2) |
| `index-stats` | none | Operational reading; gated off (exit 2) |
| `dependencies` | optional (object) | Dependency graph; gated off (exit 2) |
| `column-profiles` | required (table) | Column profile estimated from `ALL_TAB_COLUMNS` |
| `value-samples` | required (table) | Exact grouped value listing; also needs `--column` |
| `join-coverage` | required (left table) | Overlap of two columns; gated off (exit 2) |
| `database` | none | Server version and NLS settings |

Seventeen types answer on Oracle; `packages`, `procedures`, `functions`, `types`,
`synonyms`, `sequences` and `partitions` are the families that the shared catalogue
vocabulary does not have. The six operational families are present in the parser but
their dialect switches answer `False` on every Oracle today, so a run is refused with
exit 2 rather than answered with an empty list.

`NAME` rules are enforced before a connection is opened: a missing required name
exits 1; a name a type cannot use, or a flag the type does not read, exits 2. `NAME`
is the *table* for `columns`, `indexes`, `foreign-keys`, `constraints`, `partitions`,
`column-profiles` and `value-samples`; the *left table* for `join-coverage`; and an
*object* for `views`, `sequences`, `synonyms`, `procedures`, `functions` and `types`.
`tables`, `packages`, `database` and the four counter-listing operational families
take no name.

| Option | Description |
|--------|-------------|
| `--column COLUMN` | Column to sample for `value-samples`, or the left column for `join-coverage` |
| `--right-table TABLE` | Right-hand table for `join-coverage` |
| `--right-column COLUMN` | Right-hand column for `join-coverage` |
| `--include-system` | Include system tables in the listing |
| `-o`, `--output {table,json,csv,tsv}` | Output format, default `table` |
| `--async` | Run through `AsyncOracleBackend` |
| `--rich-ascii` | ASCII characters for table borders |

Exit status is **1** for a runtime failure or a missing object, and **2** when the
request cannot be served here (a type this server does not support, a name the type
cannot use, or a flag the type does not read). The schema is the user the connection
authenticates as (`--user`); there is no separate owner option, and `PUBLIC`
synonyms are not mixed into the private-synonym listing. Details of what each type
reads from the dictionary are in `src/rhosocial/activerecord/backend/impl/oracle/cli/README.md`
and in [Database Introspection](../../introspection.md).

## status — server configuration and state

```bash
python -m rhosocial.activerecord.backend.impl.oracle status all \
  --host 127.0.0.1 --port 1521 --service XEPDB1 --user system --password secret
python -m rhosocial.activerecord.backend.impl.oracle status tablespaces -o json
```

The optional positional is the status type, default `all`:

`all` / `config` / `performance` / `connections` / `storage` / `tablespaces` / `users`

`tablespaces` and `users` are the Oracle-specific sections; the others mirror the
shared status vocabulary. `-v` adds columns to the table output.

Specific options: `-o {table,json,csv,tsv}` (default `table`), `-v`, `--rich-ascii`,
`--async` and the common connection arguments. For `all`, CSV and TSV requests are
rendered as JSON, because the overview is a nested document rather than a record
table.

## partition — maintenance plans and the capability matrix

Partition maintenance for Oracle tables: the shared `status` / `list` / `plan`
/ `apply` verbs plus Oracle's `interval` and `reference` clause previews.

```bash
python -m rhosocial.activerecord.backend.impl.oracle partition status
python -m rhosocial.activerecord.backend.impl.oracle partition list --table events
python -m rhosocial.activerecord.backend.impl.oracle partition plan --table events --op build --key CREATED_AT --definition "p2026_03=DATE '2026-04-01'"
python -m rhosocial.activerecord.backend.impl.oracle partition plan --table events --op table_drop
python -m rhosocial.activerecord.backend.impl.oracle partition apply --table events --op table_drop --yes
python -m rhosocial.activerecord.backend.impl.oracle partition interval --key created_at --interval "1 MONTH" --definition "p0=DATE '2024-01-01'"
```

`build` is the CREATE-time partition clause (Oracle needs at least one
`--definition`), `table_drop` is the whole-table DROP, and `status` prints the
operation matrix. Exit codes: `0` action, `1` refused, `2` no action, `3`
structurally absent, `4` usage (including `apply` without `--yes`), `5`
execution failed. Oracle's DDL is not transactional, so an applied chain stops
and reports at the first failure.

Live walkthrough:
`src/rhosocial/activerecord/backend/impl/oracle/examples/partition_cli_regression.ps1`.

## named-expression — run a named expression

Execute a callable expression defined in a Python module by the core named-expression
framework. The positional accepts a module path (for `--list`) or a module plus
expression name.

```bash
python -m rhosocial.activerecord.backend.impl.oracle named-expression \
  myapp.queries.orders.high_value_pending \
  --service XEPDB1 --param threshold=5000 --param days=7

python -m rhosocial.activerecord.backend.impl.oracle named-expression \
  myapp.queries.orders --list
```

Specific options: `-e` / `--example NAME`, `--param KEY=VALUE` (repeatable),
`--describe`, `--dry-run`, `--list`, `--force` (allow DML/DDL), `--explain`,
`--dialect-version VERSION`. It also accepts `-o`, `--rich-ascii`, `--async` and the
common connection arguments.

## named-procedure — run a named procedure

Execute a Python class from the named-expression framework. This is **not** a PL/SQL
stored procedure: Oracle's own stored procedures are reached with `query` or through
the `introspect procedures` / `introspect packages` families, not with this command.

```bash
python -m rhosocial.activerecord.backend.impl.oracle named-procedure \
  myapp.procedures.monthly_report --service XEPDB1 \
  --param month=2026-03 --transaction step
```

Specific options: `--param KEY=VALUE` (repeatable), `--describe`, `--dry-run`,
`--list`, `--transaction {auto,step,none}` (`auto` is the default; `step` commits each
step; `none` opens no transaction). It also accepts `-o`, `--rich-ascii`, `--async`
and the common connection arguments.

## named-procedure-graph — run a procedure graph

Execute several named procedures as a DAG. The graph is looked up by qualified name.

```bash
python -m rhosocial.activerecord.backend.impl.oracle named-procedure-graph \
  myapp.npg.monthly_report --service XEPDB1 \
  --params '{"month": "2026-03"}'
```

Specific options: `--params JSON` (one JSON object), `--describe`, `--dry-run`,
`--list`, `--validate` (check for cycles and unknown dependencies), `--waves` (show
wave decomposition), `--format {json,table,text}`, `--trace` (execution trace). It
also accepts `-o`, `--rich-ascii`, `--async` and the common connection arguments.

## named-connection — manage named connections

List, show and describe connection configurations defined in Python modules. No
database connection is opened, and there are no connection or output options.

```bash
python -m rhosocial.activerecord.backend.impl.oracle named-connection \
  --list myapp.connections
python -m rhosocial.activerecord.backend.impl.oracle named-connection \
  --show myapp.connections.prod_db
python -m rhosocial.activerecord.backend.impl.oracle named-connection \
  --describe myapp.connections.prod_db --param service=XEPDB1
```

Options: `--list`, `--show QUALIFIED_NAME`, `--describe QUALIFIED_NAME`, and
`--param KEY=VALUE` (repeatable). The module or connection qualified name is a
positional argument.

## named-migration — apply or roll back a migration

Run the UP or DOWN side of a named migration class.

```bash
python -m rhosocial.activerecord.backend.impl.oracle named-migration \
  myapp.migrations.v001.CreateUsersTable --service XEPDB1 --direction up

python -m rhosocial.activerecord.backend.impl.oracle named-migration \
  myapp.migrations.v001.CreateUsersTable --service XEPDB1 --direction down
```

Specific options:

| Option | Description |
|--------|-------------|
| `--direction {up,down}` | Migration direction, default `up` |
| `--record-store PATH_OR_FQN` | JSON file or record-store class; enables dependency checks, duplicate protection and execution recording |
| `--dry-run` | Preview without changing the database |
| `--describe` | Show migration details without executing |
| `--list` | List discoverable migrations in the given module |
| `--param KEY=VALUE` | Migration parameter; repeatable |
| `--all` | Run all pending migrations in module dependency order; requires `--record-store` |
| `--single-transaction` | With `--all`, wrap the batch in one transaction and roll back the whole batch on failure |

`--all` requires the qualified name to be a module, requires `--record-store`, and is
mutually exclusive with `--list` and `--describe`. The command also accepts `-o`,
`--rich-ascii`, `--async` and the common connection arguments.

## Output formats

`query`, `introspect`, `status` and the `named-*` commands that take `-o` accept:

| Format | Description | Requires Rich |
|--------|-------------|---------------|
| `table` | Human-readable table, the default | No — falls back to JSON when Rich is absent |
| `json` | JSON document | No |
| `csv` | Comma-separated values | No |
| `tsv` | Tab-separated values | No |

`info` offers only `table` and `json`. When Rich is not installed, a `table` request
falls back to JSON instead of failing. `--rich-ascii` switches the table borders to
ASCII (`+`, `-`, `|`) for terminals that cannot render box-drawing characters.
For `status all`, CSV and TSV requests are rendered as JSON.

## See Also

- [Command Line: Inspecting Dialect Support](../cli.md) — reading the capability
  surface, provenance words and the `-vv` diagnostic view
- [Database Introspection](../../introspection.md) — what the backend reads from the
  Oracle data dictionary
- [Partitioning: DDL, Suggestions and Introspection](../../partition.md) — the
  partition vocabulary and maintenance suggestions
- [Migrations on the Oracle Backend](../migration/README.md) — Oracle-specific
  migration concerns
- [Project README](../../../README.md) — installation and quick start
