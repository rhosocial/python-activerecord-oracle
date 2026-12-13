# Command Line: Inspecting Dialect Support

The Oracle backend ships a CLI for answering, without writing code, what this dialect
answers and where it differs from the shared vocabulary — and, once connected, what
the server's own catalogue actually holds.

```bash
python -m rhosocial.activerecord.backend.impl.oracle --help
```

Subcommands: `info`, `query`, `introspect`, `status`, `partition`,
`named-expression`, `named-procedure`, `named-procedure-graph`,
`named-connection`, `named-migration`.

## `info`: no database needed

`info` builds the dialect class and connects to nothing — unless you name a connection:

```bash
python -m rhosocial.activerecord.backend.impl.oracle info
python -m rhosocial.activerecord.backend.impl.oracle info --version 19.0.0
python -m rhosocial.activerecord.backend.impl.oracle info -v
python -m rhosocial.activerecord.backend.impl.oracle info -vv
python -m rhosocial.activerecord.backend.impl.oracle info -o json
```

This is the entry point for "what does the framework believe this engine can do".
It answers the **capability surface**, not "what the server currently has".

With neither a version nor a connection, the panel says so rather than guessing:

```text
Oracle Environment Information

Oracle Version: unknown (no database connection)
```

No release is assumed. `--version 19.0.0` supplies one; naming `--host` / `--service` /
`--user` makes the command connect, read the server's own version and adapt to it (see
[After connecting](#after-connecting-status-and-introspect)).

### Reading the output

The command ends with a section like this (real output, oracle CLI, no connection):

```text
Capability Groups (support degree):
  88 groups (45 generic, 43 specific); 1054 members: 472 reuse, 255 override, 327 proprietary; 582 answers differ from the shared vocabulary

  Shared vocabulary (generic layer)
    cte                                   3 members  (3 reuse)  yes=1 no=0
    ...
  This backend's own vocabulary (specific layer)
    features                            118 members  (93 override, 25 proprietary)  yes=51 no=67
    types                                64 members  (64 proprietary)  yes=32 no=0
    locking                               9 members  (4 override, 5 proprietary)  yes=3 no=2 unresolved=1
    ...
```

The four counts are **provenance**, not switch values:

| Word | Means |
|------|-------|
| `reuse` | generic's implementation is in force |
| `override` | this backend replaced generic's |
| `proprietary` | vocabulary generic never declared — this engine's own |
| `absent` | nothing declares it |

Switches get their own tally, `yes=… no=…`. An `unresolved=…` entry means the probe
raised, not that it refused: usually the server's version is insufficient, a
compile-time extension is missing, or — offline, as here — no release was named at all
and a version-gated probe raised `DialectNotAdaptedException`. Naming a release
resolves every such entry in this panel: `info --version 19.0.0` reports no unresolved
switch at all.

The panel always ends with the groups whose answers differ from the shared vocabulary,
showing their sizes only. `-v` lists each group's differing members: which `generic:`
groups this backend has rewritten, member by member, and which `oracle:` groups are its
own vocabulary entirely.

```text
Differences from the shared vocabulary:
  oracle:analyze (2)
      format_analyze_statement
      supports_analyze
  oracle:collation (2)
      format_collation_name
      validate_collation_name
```

### `-vv`: the diagnostic view

`-vv` adds a line per member with the **answer, the provenance, and the class whose
declaration is in force**:

```text
    dialect                              12 members  (3 override, 9 proprietary)  yes=0 no=1
        format_exists_predicate                  -            override   <- OracleDialect
        format_identifier                        -            override   <- OracleDialect
        format_oracle_query_database_info_expression -            proprietary <- OracleShowDialectMixin
        format_oracle_query_instance_info_expression -            proprietary <- OracleShowDialectMixin
        format_subquery                          -            override   <- OracleDialect
        supports_database_assigned_integer_column False        proprietary <- OracleDialect
```

The column after `<-` is the one worth reading:

- provider is a **domain mixin** → normal; the answer belongs to the domain it is about
  (`OracleShowDialectMixin` owns the `V$`-backed query expressions).
- provider is the **dialect class itself** → the member was written in the composition
  skeleton, which is not a capability domain. Here the group survives because its mixin
  neighbours declare the rest, and those rows are the shape to watch for: the answer
  lives on the class rather than in the domain that owns the question.
- a switch shows `unresolved(…)` → it depends on the server or on a named release, and
  must not be read as a refusal. The text view truncates the reason to 60 characters:

```text
        supports_for_update_skip_locked          unresolved(DialectNotAdaptedException: 'Oracle' dialect has not been ad) override   <- OracleLockingMixin
```

`-o json -vv` carries the whole exception message, so use it when the truncated text is
not enough.

### `-o json`

The same structure appears under the `capability_surface` key: `target`,
`dialect_class`, `totals`, `groups`, `generic_groups`, `specific_groups`,
`differences`. Per-member detail is **not** carried by default — it repeats a
fully-qualified class name per member and dominates the payload — and is present only
at `-vv`:

```json
"supports_for_update_skip_locked": {
  "role": "switch",
  "value": null,
  "support": "override",
  "provider": "rhosocial.activerecord.backend.impl.oracle.mixins.locking.OracleLockingMixin",
  "signature": "() -> bool",
  "error": "DialectNotAdaptedException: 'Oracle' dialect has not been adapted. Call backend.introspect_and_adapt() or use backend.context() for automatic adaptation."
}
```

## `rich` is optional

With it installed the same command renders the panel; without it, the same command
prints the JSON document instead — including when `table` was asked for. Both are
correct outcomes rather than a degradation:

```bash
pip install rich          # if you want the table
```

When calling the CLI from a script, do not depend on the format — ask with `-o json`.

## After connecting: `status` and `introspect`

`info` reports what the **dialect class** answers. To learn what **this server** does,
connect first. Oracle's connection arguments are the same on every subcommand that
talks to a database:

```text
--host HOST            env: ORACLE_HOST, default: localhost
--port PORT            env: ORACLE_PORT, default: 1521
--service SERVICE      env: ORACLE_SERVICE, default: ORCL (alias: --database)
--user USER            env: ORACLE_USER, default: system
--password PASSWORD    env: ORACLE_PASSWORD
--mode {thin,thick}    Oracle client mode
--ssl {auto,require,verify-ca,verify-full,disabled}
--named-connection QUALIFIED_NAME   plus --conn-param KEY=VALUE
--async                use the asynchronous backend
```

### `status`: the server's live configuration and state

```bash
python -m rhosocial.activerecord.backend.impl.oracle status all \
  --host 127.0.0.1 --port 1521 --service XEPDB1 --user system --password secret
python -m rhosocial.activerecord.backend.impl.oracle status tablespaces -o json
```

Sections: `all`, `config`, `performance`, `connections`, `storage`, `tablespaces`,
`users`. Live values — the server version, `V$PARAMETER` settings, counters, tablespace
and user state — complementing `info`'s static answers.

### `introspect`: the catalogue

```bash
python -m rhosocial.activerecord.backend.impl.oracle introspect tables -o json \
  --service XEPDB1 --user system --password secret
python -m rhosocial.activerecord.backend.impl.oracle introspect columns orders -o json
python -m rhosocial.activerecord.backend.impl.oracle introspect indexes orders -o json
python -m rhosocial.activerecord.backend.impl.oracle introspect constraints orders -o json
```

This reads the catalogue: which tables, columns, indexes, constraints, views,
sequences, triggers and routines really exist. It is a different question from the
capability surface — the surface says "which statements can I render", introspection
says "what the database actually holds".

Oracle-specific families are part of the list: `synonyms`, `packages`, `partitions`
and `types`, plus the two data families `column-profiles` (an estimate from
`ALL_TAB_COLUMNS`) and `value-samples` (an exact scan). The operational families
(`unused-indexes`, `table-stats`, `runtime`, `index-stats`, `dependencies`,
`join-coverage`) are declared unsupported by this dialect and are refused with exit
**2** rather than run. Exit **1** means a runtime failure or a missing object.

`NAME` is a table for `columns` / `indexes` / `foreign-keys` / `constraints` /
`partitions`, and an object for `views` / `sequences` / `synonyms` / `procedures` /
`functions` / `types`.

### The version changes the answers

After connecting, the backend runs `introspect_and_adapt()`, rebuilding the dialect with
the server's base version, its full version string and the release-update component.
Only then do `supports_*()` answers reflect **that server** rather than the class's
defaults. For Oracle this matters more than for a fixed-release engine, because the
gates read the release:

| Question | 21c class | 23.0 line (23ai / 26ai) |
|----------|-----------|-------------------------|
| `supports_boolean_type()` | `False` | `True` |
| `supports_vector_type()` | `False` | `True` |
| `supports_json_duality()` | `False` | `True` |
| `supports_for_update_skip_locked()` | `True` | `True` |

The version tuple is not always the product name. On the servers this backend was
measured against, 26ai reports `VERSION = 23.0.0.0.0` — 26ai is the branding of the
23.0 line — with its full version `23.26.1.0.0`, where `26` is the release update and
the `26` in the product name; that same 21c server reports `21.3.0.0.0`. An unadapted
dialect refuses version-gated probes (`DialectNotAdaptedException`) instead of
answering against an invented number, which is exactly what the `unresolved` entries
above are.

So the same backend:

- answers "what the class can do" in `info` (the conservative answer when the version is
  unknown);
- may answer differently for the same question once connected and adapted.

To decide whether a version-gated feature is usable, the order matters: connect, adapt,
then ask.

```bash
python -m rhosocial.activerecord.backend.impl.oracle status config --service XEPDB1 --user system
python -m rhosocial.activerecord.backend.impl.oracle info --service XEPDB1 --user system -vv
```

A probe that reads `unresolved(…)` offline usually becomes a definite yes or no once
connected. To see the 23ai answers without a 23ai server, name the release:
`info --version 23.0.0`.

## `partition`: maintenance plans and exit codes

The partition group exposes the shared verbs `status`, `list`, `plan` and
`apply`, plus Oracle's `interval` and `reference` clause previews:

```bash
python -m rhosocial.activerecord.backend.impl.oracle partition status
python -m rhosocial.activerecord.backend.impl.oracle partition list --table events
python -m rhosocial.activerecord.backend.impl.oracle partition plan --table events --op build --key CREATED_AT --definition "p2026_03=DATE '2026-04-01'"
python -m rhosocial.activerecord.backend.impl.oracle partition plan --table events --op table_drop
python -m rhosocial.activerecord.backend.impl.oracle partition apply --table events --op table_drop --yes
python -m rhosocial.activerecord.backend.impl.oracle partition interval --key created_at --interval "1 MONTH" --definition "p0=DATE '2024-01-01'"
```

`status` prints the operation matrix (probe, value, protocol implemented or
absent). `build` is the CREATE-time partition clause -- Oracle needs at least
one `--definition` -- and `table_drop` is the whole-table DROP. `plan` renders
the suggestion and executes nothing; `apply` executes a valued chain only with
`--yes`.

Exit codes are shared by every backend:

| Exit | Meaning |
|------|---------|
| `0` | action: a valued suggestion, or a successful listing/status |
| `1` | refused: no mechanism for the request; `alternatives` names what to try instead |
| `2` | no action: a satisfied no-op (for example retention with nothing to drop) |
| `3` | structurally absent: the backend does not implement the operation's suggestion protocol |
| `4` | usage: a missing argument, an unknown strategy, or `apply` without `--yes` |
| `5` | execution failed: a statement in the applied chain raised |

The equivalent-support note appears when a capability probe says `False` but
the suggestion is still valued; `build` and `table_drop` have no probe of their
own, so the note never applies to them. Oracle DDL is not transactional, so an
applied chain stops and reports at the first failure.

## The same implementation, from code

The CLI and your code use one kernel:

```python
from rhosocial.activerecord.backend.dialect import describe_dialect
from rhosocial.activerecord.backend.impl.oracle.dialect import OracleDialect

surface = describe_dialect(OracleDialect())                               # summary
detailed = describe_dialect(OracleDialect(version=(23, 0, 0)), include_member_detail=True)  # diagnostic
```

`describe_dialect` needs only the dialect class, never a connection — the same reason
`info` works offline.

## See also

- **[CLI usage](cli/README.md)** — the complete subcommand list, connection flags,
  introspection types and output formats
- **[Introspection](../introspection.md)** — what the backend reads from the dictionary
- **[Partitioning: DDL, Suggestions and Introspection](../partition.md)** — this
  backend's own vocabulary for partition maintenance
- **[The Generic and Specific Layers](https://github.com/Rhosocial/python-activerecord/blob/main/docs/en_US/backend/capability-surface.md)** — groups,
  provenance states and composition strategies
