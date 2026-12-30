# EXPLAIN 与执行计划分�?
Oracle 没有客户端侧�?`EXPLAIN` 结果集：`EXPLAIN PLAN [SET STATEMENT_ID ...] FOR <statement>` 把计划写�?`PLAN_TABLE`，再由对该表的查询把行取回。本后端把这两步都做完，并返回类型化结果�?
## 后端实际执行的语�?
`backend.explain(expression, options=None)` 和其他语句一样，通过表达式层与方言构�?SQL�?
1. 被包装的语句渲染�?`EXPLAIN PLAN FOR <statement>`�?2. 后端为它加上新的 `STATEMENT_ID` 并执行，且不请求客户端结果集�?3. �?`WHERE STATEMENT_ID = ?` 读回 `PLAN_TABLE`，因此并发的 EXPLAIN 不会把行混进这次计划�?
`OracleDialect.format_explain_statement()` �?Oracle 语法里不存在的选项子句（`ANALYZE`、非 `TEXT` �?`FORMAT`、`COSTS OFF`、`BUFFERS`、`VERBOSE`、`TIMING`、`SETTINGS`、`WAL`）抛�?`UnsupportedFeatureError`，而不是悄悄丢弃：回答一个调用方没问的问题是更糟的结果�?
## 对外暴露�?API

| 调用 | 结果 |
|------|------|
| `backend.explain(query_statement)` | `OracleExplainResult`（同步后端） |
| `await backend.explain(query_statement)` | `OracleExplainResult`（异步后端） |
| `backend.execute("EXPLAIN PLAN FOR ...")` | 原始 `QueryResult`，其 `data` �?`PLAN_TABLE` 的行 |

类型�?API 接收表达式而非 SQL 文本，这是核�?`SyncExplainBackendMixin` / `AsyncExplainBackendMixin` 给定的契约：mixin 通过方言渲染表达式，并解�?`fetch_all()` 返回的行。同步与异步是各自后端类上的独立实现；只有纯粹的行解析通过 `OracleBackendMixin._parse_explain_result` 共享�?
已经自带 `STATEMENT_ID` �?SQL 不会被改写——该 id 与它的行属于调用方——通过 `backend.execute(...)` 读回原始行。共�?CLI �?`explain` 子命令走的就是这条路径，因此它打印计划行而不是类型化对象�?
## `OracleExplainResult`

`OracleExplainResult` 继承核心�?`BaseExplainResult`，因此带�?`raw_rows`、`sql`、`duration`。它新增�?
| 字段 | 含义 |
|------|------|
| `statement_id` | 这份计划写入 `PLAN_TABLE` 时使用的标记 |
| `rows` | 下方类型化行，扁平保存，顺序�?`ID` 给出的顺�?|
| `root` | `create_tree()` 之后没有父行（`PARENT_ID` 为空�?`0`）的那一�?|

`OracleExplainRow` 建模的是后端真正查询的列：`ID`、`PARENT_ID`、`DEPTH`、`POSITION`、`OPERATION`、`OPTIONS`、`OBJECT_NAME`、`OBJECT_TYPE`、`COST`、`CARDINALITY`、`BYTES`、`ACCESS_PREDICATES`、`FILTER_PREDICATES`、`PROJECTION`。id �?depth 是可空整数，文本可空，三个估算值接受整数、浮点数�?Oracle 以文本给出的十进制——这是宽容，不是猜测�?
有两个列值得单独说明�?
- **`POSITION`** 是该行在父行子节点中的位置。`ID` 按创建顺序分配，通常与之一致，�?`POSITION` 才是 Oracle 记录的兄弟顺序�?- **`PROJECTION`** 是该步骤需要的列集合；覆盖索引问题问的正是这个事实�?
`OTHER_XML` **�?*在查询列表中。它是体积很大的不透明 CLOB/XML 负载（outline 数据、SQL id、分区信息），没有任何类型化字段读取它；把它查出来会让每�?EXPLAIN 都为一段只被原样携带、从不解释的值支�?CLOB 传输。需要它的调用方可以自己�?`PLAN_TABLE` 投影；每个原始字典单元格仍保存在 `OracleExplainResult.raw_rows` 中�?
## 索引使用结论

`result.analyze_index_usage()` 返回核心共享 `IndexUsage` 枚举中的一个成员（`rhosocial.activerecord.backend.explain.usage`）。三个委托属性把常见问题变成一次调用：

| 属�?| �?`True` 的条�?|
|------|------------------|
| `is_full_scan` | 计划中存在全量关系扫�?|
| `is_index_used` | 计划使用了索引（覆盖或回表） |
| `is_covering_index` | 计划的索引访问不需要回�?|

`result.row_index_usage(row)` 对单行分类，`result.row_access_kind(row)` 给出汇总成计划级结论的五种访问类别（`full_scan`、`index_lookup`、`index_access`、`unclassified_table_access`、`structural`）�?
### 单行如何分类

`OPERATION` �?`OPTIONS` 先去空白并转大写，再�?Oracle 的词汇表（`OraclePlanOperationCatalogue`）精确比较。不从子串、也不从列名推断任何东西�?
| �?| 访问类别 |
|----|----------|
| `TABLE ACCESS` + `FULL`（以�?`MAT_VIEW ACCESS`、`MAT_VIEW REWRITE ACCESS`�?| 全量扫描 |
| `TABLE ACCESS` + `BY INDEX ROWID` / `BY INDEX ROWID BATCHED`（以及对应的 `BY GLOBAL INDEX ROWID` 两种写法�?| 回表 |
| `INDEX` + `RANGE SCAN`、`RANGE SCAN DESCENDING`、`RANGE SCAN (MIN/MAX)`、`UNIQUE SCAN`、`FULL SCAN`、`FULL SCAN DESCENDING`、`FULL SCAN (MIN/MAX)`、`FAST FULL SCAN`、`FAST FULL SCAN DESCENDING`、`SKIP SCAN`、`DOMAIN INDEX` | 索引访问；若其上方有回表步骤则为回表 |
| `BITMAP INDEX`（任意扫描选项�?| 索引访问；若其上方有回表步骤则为回表 |
| `BITMAP CONVERSION` + `TO ROWIDS` | 索引访问；若其上方有回表步骤则为回表 |
| 其他 `TABLE ACCESS`（如 `BY USER ROWID`、`SAMPLE`�?| 未分类的表访�?|
| `SELECT STATEMENT`、连接、排序、聚合及其它 | 结构�?|

`BITMAP CONVERSION` + `FROM ROWIDS` 不是索引读取；`INDEX` 行的选项若不是扫描名也不分类——无法识别的写法绝不会被提升为一个结论�?
### 覆盖与回表的精确定义

**当计划树中没有任�?`TABLE ACCESS BY INDEX ROWID` 步骤位于该索引访问之上时，它就是覆盖�?*（祖先关系通过 `PARENT_ID` 解析）。回表步骤就是取回行的那一步：索引给出 rowid，再读表取行。因此没有回表步骤的 `INDEX FAST FULL SCAN` 是覆盖的——它把索引本身当作表来读�?
索引组织表把行保存在索引里，因此 IOT 上没有回表行的索引扫描按定义就是覆盖的。IOT 上的二级索引存储的是主键（逻辑 rowid），通过它取行时仍然会出�?`TABLE ACCESS BY INDEX ROWID` 步骤，按回表报告�?
### 优先�?
一个计划可能包含多个访问（连接的两侧、位图计划的转换与索引步骤），所以结论是按计划给出，顺序固定�?
1. 存在任何全量扫描 �?`full_scan`。一个被全量扫描的关系就是用户要处理的事实，即使连接另一侧用了覆盖索引�?2. 否则存在任何回表（`TABLE ACCESS BY INDEX ROWID` 行，或其下的索引访问）→ `index_with_lookup`�?3. 否则存在未分类的表访�?�?`unknown`；计划无法证明覆盖�?4. 否则存在覆盖的索引访�?�?`covering_index`�?5. 否则（没有任何关系访问，包括空计划）�?`unknown`�?
绝不会仅因为存在索引访问就宣称覆盖：计划中任何位置的回表行都会否定它，无法分类的表访问同样会否定它�?
`OraclePlanAccessSummary` 保存结论背后的行计数（`full_scan_rows`、`index_lookup_rows`、`index_access_rows`、`unclassified_table_access_rows`），可通过 `result.access_summary()` 取得。回表行与其下的索引扫描都会报告回表，因此计数器是按类别计行，而不是统计不同的关系访问数�?
## CLI

`python -m rhosocial.activerecord.backend.impl.oracle explain` 接受共享命令的输入方式，打印 `PLAN_TABLE` 返回的行。上面的类型化结果是�?API；CLI 输出的是原始计划�?
## 验证

分类器以 Oracle 调优指南给出的计划形态做离线单元测试（全量扫描、带回表步骤的范围扫描、单独的快速全索引扫描、带回表的位图计划、混合两者的连接，以及空计划）。`EXPLAIN PLAN` + `PLAN_TABLE` 的往返需要真实服务器，由 CI 覆盖�?