# EXPLAIN and Plan Analysis

Oracle has no client-side `EXPLAIN` result set. `EXPLAIN PLAN [SET STATEMENT_ID ...] FOR <statement>` writes its answer into `PLAN_TABLE`, and a query against that table is what returns the rows. The backend performs both halves and hands back a typed result.

## What the Backend Runs

`backend.explain(expression, options=None)` builds the statement through the expression layer and the dialect, exactly as every other statement is built:

1. the wrapped statement renders as `EXPLAIN PLAN FOR <statement>`;
2. the backend tags it with a fresh `STATEMENT_ID` and executes it, asking for no client result set;
3. it reads `PLAN_TABLE` back with `WHERE STATEMENT_ID = ?`, so a concurrent EXPLAIN cannot leak rows into this plan.

`OracleDialect.format_explain_statement()` refuses the option clauses Oracle's grammar does not have (`ANALYZE`, a non-`TEXT` `FORMAT`, `COSTS OFF`, `BUFFERS`, `VERBOSE`, `TIMING`, `SETTINGS`, `WAL`) with `UnsupportedFeatureError` rather than dropping them: answering a question the caller did not ask is worse than refusing.

## The Exposed API

| Call | Result |
|------|--------|
| `backend.explain(query_statement)` | `OracleExplainResult` (sync backend) |
| `await backend.explain(query_statement)` | `OracleExplainResult` (async backend) |
| `backend.execute("EXPLAIN PLAN FOR ...")` | the raw `QueryResult` whose `data` holds the `PLAN_TABLE` rows |

The typed API takes an expression, not SQL text, because that is the contract core's `SyncExplainBackendMixin` / `AsyncExplainBackendMixin` define: the mixin renders the expression through the dialect and parses what `fetch_all()` returned. Sync and async are independent implementations on their respective backend classes; only the pure row parsing is shared through `OracleBackendMixin._parse_explain_result`.

A SQL string that already names its own `STATEMENT_ID` is left alone -- the caller owns that id and its rows -- and is read back through `backend.execute(...)` as raw rows. The shared CLI `explain` subcommand uses that path, so it prints plan rows rather than a typed object.

## `OracleExplainResult`

`OracleExplainResult` extends core's `BaseExplainResult`, so `raw_rows`, `sql` and `duration` are present. It adds:

| Field | Meaning |
|-------|---------|
| `statement_id` | the `PLAN_TABLE` tag this plan was written under |
| `rows` | the typed rows below, flat, in the order `ID` gave them |
| `root` | the row with no parent (`PARENT_ID` null or `0`), after `create_tree()` |

`OracleExplainRow` models the columns the backend actually selects: `ID`, `PARENT_ID`, `DEPTH`, `POSITION`, `OPERATION`, `OPTIONS`, `OBJECT_NAME`, `OBJECT_TYPE`, `COST`, `CARDINALITY`, `BYTES`, `ACCESS_PREDICATES`, `FILTER_PREDICATES`, `PROJECTION`. Ids and depths are optional integers, text is optional, and the three estimated numbers accept an integer, a float, or Oracle's decimal-as-text spelling -- a tolerance, not a guess.

Two columns are worth naming:

- **`POSITION`** is the row's position among its parent's children. `ID` is assigned in creation order and usually follows it, but `POSITION` is the sibling order Oracle actually recorded.
- **`PROJECTION`** is the set of columns the step needed; that is the fact a covering-index question is asked about.

`OTHER_XML` is **not** projected. It is a large opaque CLOB/XML payload (outline data, SQL ids, partition information) that no typed field reads; selecting it would make every EXPLAIN pay a CLOB transfer for a value the result only carries unexamined. A caller that needs it can project it from `PLAN_TABLE` itself, and every raw dictionary cell stays on `OracleExplainResult.raw_rows`.

## Index-Usage Verdict

`result.analyze_index_usage()` returns one member of core's shared `IndexUsage` enum (`rhosocial.activerecord.backend.explain.usage`). Three delegating properties make the common questions one call:

| Property | `True` when |
|----------|-------------|
| `is_full_scan` | the plan contains a full relation scan |
| `is_index_used` | the plan uses an index, covering or with a lookup |
| `is_covering_index` | the plan's index accesses need no table lookup |

`result.row_index_usage(row)` classifies one row, and `result.row_access_kind(row)` exposes the four kinds (`full_scan`, `index_lookup`, `index_access`, `unclassified_table_access`, `structural`) the plan-level verdict is aggregated from.

### How a Row Is Classified

`OPERATION` and `OPTIONS` are trimmed and upper-cased, then compared exactly against Oracle's vocabulary (`OraclePlanOperationCatalogue`). Nothing is inferred from substrings or from a column name.

| Row | Access kind |
|-----|-------------|
| `TABLE ACCESS` with `FULL` (also `MAT_VIEW ACCESS`, `MAT_VIEW REWRITE ACCESS`) | full scan |
| `TABLE ACCESS` with `BY INDEX ROWID` or `BY INDEX ROWID BATCHED` (also the `BY GLOBAL INDEX ROWID` pair) | index lookup |
| `INDEX` with `RANGE SCAN`, `RANGE SCAN DESCENDING`, `RANGE SCAN (MIN/MAX)`, `UNIQUE SCAN`, `FULL SCAN`, `FULL SCAN DESCENDING`, `FULL SCAN (MIN/MAX)`, `FAST FULL SCAN`, `FAST FULL SCAN DESCENDING`, `SKIP SCAN` or `DOMAIN INDEX` | index access, or lookup when a rowid step is above it |
| `BITMAP INDEX` (any scan option) | index access, or lookup when a rowid step is above it |
| `BITMAP CONVERSION` with `TO ROWIDS` | index access, or lookup when a rowid step is above it |
| any other `TABLE ACCESS` (e.g. `BY USER ROWID`, `SAMPLE`) | unclassified table access |
| `SELECT STATEMENT`, joins, sorts, aggregation, anything else | structural |

`BITMAP CONVERSION` with `FROM ROWIDS` is not an index read, and an `INDEX` row whose option is not a scan name is not classified -- an unrecognised spelling is never promoted to a claim.

### Covering Versus Lookup, Precisely

**An index access is covering when no `TABLE ACCESS BY INDEX ROWID` step sits above it** in the plan tree (ancestry is resolved through `PARENT_ID`). The lookup step is the 回表 step: the index yielded rowids and the table was read to fetch the rows. An `INDEX FAST FULL SCAN` with no rowid step is therefore covering -- it reads the index itself as if it were a table.

An index-organized table keeps its rows inside the index, so an index scan on an IOT with no lookup row is covering by construction. A secondary index on an IOT stores the primary key (a logical rowid), and fetching a row through it still shows a `TABLE ACCESS BY INDEX ROWID` step, which is reported as a lookup.

### Precedence

A plan can contain several accesses (a join's two sides, a bitmap plan's conversion and index steps), so the verdict is per plan and uses a fixed order:

1. any full scan -> `full_scan`. One fully scanned relation is the fact users act on, even when a join's other side uses a covering index.
2. else any lookup (a `TABLE ACCESS BY INDEX ROWID` row, or an index access beneath one) -> `index_with_lookup`.
3. else any unclassified table access -> `unknown`; the plan cannot prove the covering claim.
4. else any covering index access -> `covering_index`.
5. else (no relation access at all, including an empty plan) -> `unknown`.

A covering claim is never made merely because an index access is present: a lookup row anywhere in the plan defeats it, and so does a table access the plan does not let us classify.

`OraclePlanAccessSummary` holds the row counts behind the verdict (`full_scan_rows`, `index_lookup_rows`, `index_access_rows`, `unclassified_table_access_rows`) and is available through `result.access_summary()`. A lookup and the index scan beneath it both report the lookup, so the counters count rows by kind; they are not a count of distinct relation accesses.

## CLI

`python -m rhosocial.activerecord.backend.impl.oracle explain` accepts the shared command's input modes and prints the rows `PLAN_TABLE` returned. The typed result above is the library API; the CLI output is the raw plan.

## Verification

The classifier is unit-tested offline against the plan shapes Oracle's tuning guide prints (full scan, range scan with a rowid step, fast full scan alone, bitmap plan with a lookup, a join mixing both, and an empty plan). The `EXPLAIN PLAN` + `PLAN_TABLE` round trip needs a real server and is covered by CI.
