# 命令行：查看方言支持情况

Oracle 后端自带一个 CLI，用于在不写代码的情况下查看"这个方言答什么、与共有词汇差在哪"，
以及在连上服务器之后读取真实的库结构。

```bash
python -m rhosocial.activerecord.backend.impl.oracle --help
```

子命令：`info`、`query`、`introspect`、`status`、`partition`、`named-expression`、
`named-procedure`、`named-procedure-graph`、`named-connection`、`named-migration`。

## `info`：不需要数据库

`info` 只构造方言类，不连接任何服务器——除非你明确指定了连接：

```bash
python -m rhosocial.activerecord.backend.impl.oracle info
python -m rhosocial.activerecord.backend.impl.oracle info --version 19.0.0
python -m rhosocial.activerecord.backend.impl.oracle info -v
python -m rhosocial.activerecord.backend.impl.oracle info -vv
python -m rhosocial.activerecord.backend.impl.oracle info -o json
```

这是判断"框架认为这个引擎能做什么"的入口。它回答的是**能力面**，不是"服务器此刻有什么"。

既没给版本、也没给连接时，面板如实说明，不做猜测：

```text
Oracle Environment Information

Oracle Version: unknown (no database connection)
```

它不会假定某个发行版。`--version 19.0.0` 用于显式指定一个；若给了 `--host` /
`--service` / `--user`，该命令会连接、读取服务器自己的版本并据此适配（见下文
[连上服务器之后](#连上服务器之后status-与-introspect)）。

### 读输出

末尾会多出一节（以下为真实输出，未连接时运行）：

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

四个数字是**来由**，不是开关值：

| 词 | 含义 |
|---|---|
| `reuse` | 通用层的实现在生效 |
| `override` | 本后端替换了通用层的 |
| `proprietary` | 通用层从未声明的词汇，本引擎自有 |
| `absent` | 无人声明 |

开关另有一行统计：`yes=… no=…`。若出现 `unresolved=…`，表示那个探针抛了异常，
**不是**"拒绝"：通常是服务器版本不足、编译期扩展缺失，或者——像这里未连接的情形——
根本没有指定发行版，版本相关的探针抛出 `DialectNotAdaptedException`。指定一个发行版即可
消掉本面板里的全部此类条目：`info --version 19.0.0` 不会报告任何 unresolved 开关。

面板末尾总会列出"与共有词汇不同"的组，但只给规模；加 `-v` 才展开每个组里具体哪些
成员不同：哪些 `generic:` 组被本后端改写了哪些成员，以及哪些 `oracle:` 组整体属于自有
词汇。

```text
Differences from the shared vocabulary:
  oracle:analyze (2)
      format_analyze_statement
      supports_analyze
  oracle:collation (2)
      format_collation_name
      validate_collation_name
```

### `-vv`：诊断视图

`-vv` 会为每个成员追加一行，给出**答案、来由、以及生效声明的类**：

```text
    dialect                              12 members  (3 override, 9 proprietary)  yes=0 no=1
        format_exists_predicate                  -            override   <- OracleDialect
        format_identifier                        -            override   <- OracleDialect
        format_oracle_query_database_info_expression -            proprietary <- OracleShowDialectMixin
        format_oracle_query_instance_info_expression -            proprietary <- OracleShowDialectMixin
        format_subquery                          -            override   <- OracleDialect
        supports_database_assigned_integer_column False        proprietary <- OracleDialect
```

`<-` 右边那一列最值得看：

- 提供者是某个**域 mixin** → 正常，答案属于它所在的域（`OracleShowDialectMixin`
  负责那些基于 `V$` 的查询表达式）。
- 提供者是**方言类自身** → 答案写在了组合骨架上，而那里不是能力域。这里的组因为
  其余成员由 mixin 声明而仍然存在；这几行才是需要留意的形状：答案落在类上，而不是
  落在拥有该问题的域里。
- 开关显示 `unresolved(…)` → 依赖服务器或已指定的发行版，不可当作拒绝。文本视图把
  原因截断到 60 个字符：

```text
        supports_for_update_skip_locked          unresolved(DialectNotAdaptedException: 'Oracle' dialect has not been ad) override   <- OracleLockingMixin
```

需要完整异常信息时用 `-o json -vv`，那里带出整个消息。

### `-o json`

JSON 里同一个结构位于 `capability_surface` 键下，含 `target`、`dialect_class`、
`totals`、`groups`、`generic_groups`、`specific_groups`、`differences`。成员的逐项
细节**默认不携带**——它按成员重复一个全限定类名，会占掉绝大部分体积；只有 `-vv`
时才带上：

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

## `rich` 是可选依赖

装了就渲染成面板；没装则同一命令改为输出 JSON 文档——即使请求的是 `table` 也一样。
两者都是正常结果，不是降级错误：

```bash
pip install rich          # 想要表格
```

程序化调用时不要依赖输出格式，用 `-o json` 明确请求。

## 连上服务器之后：`status` 与 `introspect`

`info` 说的是**方言类**的答案；要判断**这台服务器**的真实情况，需要先连接。所有要连库的
子命令共用同一组连接参数：

```text
--host HOST            环境变量 ORACLE_HOST，默认 localhost
--port PORT            环境变量 ORACLE_PORT，默认 1521
--service SERVICE      环境变量 ORACLE_SERVICE，默认 ORCL（别名 --database）
--user USER            环境变量 ORACLE_USER，默认 system
--password PASSWORD    环境变量 ORACLE_PASSWORD
--mode {thin,thick}    Oracle 客户端模式
--ssl {auto,require,verify-ca,verify-full,disabled}
--named-connection QUALIFIED_NAME   配合 --conn-param KEY=VALUE
--async                使用异步后端
```

### `status`：服务器此刻的配置与状态

```bash
python -m rhosocial.activerecord.backend.impl.oracle status all \
  --host 127.0.0.1 --port 1521 --service XEPDB1 --user system --password secret
python -m rhosocial.activerecord.backend.impl.oracle status tablespaces -o json
```

分区：`all`、`config`、`performance`、`connections`、`storage`、`tablespaces`、
`users`。它返回的是活值——服务器版本、`V$PARAMETER` 设置、计数、表空间与用户状态——
与 `info` 的静态答案互补。

### `introspect`：库结构

```bash
python -m rhosocial.activerecord.backend.impl.oracle introspect tables -o json \
  --service XEPDB1 --user system --password secret
python -m rhosocial.activerecord.backend.impl.oracle introspect columns orders -o json
python -m rhosocial.activerecord.backend.impl.oracle introspect indexes orders -o json
python -m rhosocial.activerecord.backend.impl.oracle introspect constraints orders -o json
```

这一步读的是 catalogue：真实存在哪些表、列、索引、约束、视图、序列、触发器和例程。
它与能力面是两个不同的问题——能力面说"我能渲染什么语句"，内省说"库里实际有什么"。

Oracle 特有的族也在列表里：`synonyms`、`packages`、`partitions`、`types`，以及两个
数据族 `column-profiles`（读 `ALL_TAB_COLUMNS` 的估算）与 `value-samples`（真实扫描）。
运维族（`unused-indexes`、`table-stats`、`runtime`、`index-stats`、`dependencies`、
`join-coverage`）在本方言上声明为不支持，直接以退出码 **2** 拒绝，而不是跑出空结果。
退出码 **1** 表示运行期失败或对象不存在。

`NAME` 对 `columns` / `indexes` / `foreign-keys` / `constraints` / `partitions` 是表名，
对 `views` / `sequences` / `synonyms` / `procedures` / `functions` / `types` 是对象名。

### 版本会改变答案

后端连上服务器后会执行 `introspect_and_adapt()`，用服务器的基准版本、完整版本串和
发布更新号重建方言。此后 `supports_*()` 的回答才反映**这台服务器**，而不是类上的默认值。
对 Oracle 来说这比固定发行版的引擎更重要——这些开关读的就是发行版：

| 问题 | 21c 的方言类 | 23.0 线（23ai / 26ai） |
|------|--------------|------------------------|
| `supports_boolean_type()` | `False` | `True` |
| `supports_vector_type()` | `False` | `True` |
| `supports_json_duality()` | `False` | `True` |
| `supports_for_update_skip_locked()` | `True` | `True` |

版本元组并不总等于产品名。在本后端测量过的服务器上，26ai 报的是 `VERSION = 23.0.0.0.0`——
26ai 是 23.0 线的品牌名——完整版本为 `23.26.1.0.0`，其中 `26` 是发布更新号，也正是
产品名里的那个 26；同一批测量里的 21c 报 `21.3.0.0.0`。未适配的方言对版本相关探针抛出
`DialectNotAdaptedException`，而不是按一个凭空设定的数字作答——上面那些 `unresolved`
条目正是这个状态。

所以同一个后端：

- 在 `info` 里答的是"类能做什么"（版本未知时的保守答案）；
- 在连接并适配之后，同一个问题的答案可能不同。

要判断一个版本相关的特性到底能不能用，正确顺序是：连接、适配、再问。

```bash
python -m rhosocial.activerecord.backend.impl.oracle status config --service XEPDB1 --user system
python -m rhosocial.activerecord.backend.impl.oracle info --service XEPDB1 --user system -vv
```

若某探针在未连接时显示 `unresolved(…)`，连上之后再问通常会得到明确的是/否。
手上没有 23ai 服务器时，也可以直接点名发行版看 23ai 的答案：`info --version 23.0.0`。

## `partition`：维护计划与退出码

partition 组提供共有的 `status`、`list`、`plan`、`apply` 动词，以及 Oracle 的
`interval` 与 `reference` 子句预览：

```bash
python -m rhosocial.activerecord.backend.impl.oracle partition status
python -m rhosocial.activerecord.backend.impl.oracle partition list --table events
python -m rhosocial.activerecord.backend.impl.oracle partition plan --table events --op build --key CREATED_AT --definition "p2026_03=DATE '2026-04-01'"
python -m rhosocial.activerecord.backend.impl.oracle partition plan --table events --op table_drop
python -m rhosocial.activerecord.backend.impl.oracle partition apply --table events --op table_drop --yes
python -m rhosocial.activerecord.backend.impl.oracle partition interval --key created_at --interval "1 MONTH" --definition "p0=DATE '2024-01-01'"
```

`status` 打印操作矩阵（探针、取值、协议 implemented 或 absent）。`build` 是建表时的分区
子句——Oracle 至少需要一个 `--definition`；`table_drop` 是整表删除。`plan` 只渲染建议、
不执行；`apply` 仅在带 `--yes` 时执行 valued 链。

退出码由所有后端共用：

| 退出码 | 含义 |
|--------|------|
| `0` | 有动作：valued 建议，或成功的列表/状态输出 |
| `1` | 拒绝：后端对该请求没有机制；`alternatives` 给出可改用的方向 |
| `2` | 无动作：satisfied 的空操作（例如 retention 没有可淘汰的分区） |
| `3` | 结构上不存在：后端未实现该操作的建议协议 |
| `4` | 用法错误：缺少参数、未知策略，或 `apply` 未带 `--yes` |
| `5` | 执行失败：已应用的链中有语句抛错 |

当能力探针为 `False`、但建议仍为 valued 时会打印等价支持提示；`build` 与 `table_drop`
没有自己的探针，因此该提示永不适用于它们。Oracle 的 DDL 不可事务化，已应用的链在第一次
失败处停止并报告。

## 与代码里调用同一份实现

CLI 与程序用的是同一套内核：

```python
from rhosocial.activerecord.backend.dialect import describe_dialect
from rhosocial.activerecord.backend.impl.oracle.dialect import OracleDialect

surface = describe_dialect(OracleDialect())                               # 摘要
detailed = describe_dialect(OracleDialect(version=(23, 0, 0)), include_member_detail=True)  # 诊断视图
```

`describe_dialect` 只需要方言类，不需要连接——这与 `info` 离线可用的原因是同一个。

## 相关文档

- **[CLI 用法](cli/README.md)** —— 完整子命令列表、连接参数与内省类型
- **[内省](../introspection.md)** —— 后端从数据字典里读到的内容
- **[分区：DDL、建议与内省](../partition.md)** —— 本后端在分区维护上的自有词汇
- **[通用层与具体层](https://github.com/Rhosocial/python-activerecord/blob/main/docs/zh_CN/backend/capability-surface.md)** —— 能力组、来由状态与组合策略
