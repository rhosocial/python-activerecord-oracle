# 命令行界面

Oracle 后端提供九个命令行子命令：四个直接与 Oracle 交互（`info`、`query`、
`introspect`、`status`），五个封装核心库的命名特性（`named-expression`、
`named-procedure`、`named-procedure-graph`、`named-connection`、`named-migration`）。

## 入口

安装该包会注册 `pyproject.toml` 中 `[project.scripts]` 声明的
`rhosocial-activerecord-oracle` 脚本。同一个入口也可以当作模块运行：

```bash
pip install rhosocial-activerecord-oracle

rhosocial-activerecord-oracle <command> [options]
python -m rhosocial.activerecord.backend.impl.oracle <command> [options]
```

不带任何命令运行时会打印命令列表并以退出码 1 结束。

| 子命令 | 用途 | 是否需要连接 |
|--------|------|--------------|
| `info` | 环境、版本与能力报告 | 否——仅当显式指定连接时才连库 |
| `query` | 执行 SQL 并打印结果 | 是 |
| `introspect` | 读取数据字典 | 是 |
| `status` | 服务器配置与状态 | 是 |
| `named-expression` | 执行 Python 定义的命名表达式 | 是 |
| `named-procedure` | 执行 Python 定义的命名过程 | 是 |
| `named-procedure-graph` | 执行命名过程组成的过程图 | 是 |
| `named-connection` | 列出、查看或预览命名连接 | 否 |
| `named-migration` | 应用或回滚命名迁移 | 是 |

## 通用连接参数

下面这组参数来自 `add_connection_args`，会附加到每一个需要打开数据库的子命令：
`info`、`query`、`introspect`、`status`，以及四个需要连接库的 `named-*` 命令。
`named-connection` 不接收其中任何一个：它只读取 Python 模块，从不连接数据库。

| 参数 | 环境变量 | 默认值 | 说明 |
|------|----------|--------|------|
| `--host` | `ORACLE_HOST` | `localhost` | 数据库主机 |
| `--port` | `ORACLE_PORT` | `1521` | 数据库端口 |
| `--service` / `--database` | `ORACLE_SERVICE` | `ORCL` | Oracle 服务名；`--database` 是别名 |
| `--user` | `ORACLE_USER` | `system` | 数据库用户 |
| `--password` | `ORACLE_PASSWORD` | 空 | 数据库密码 |
| `--ssl` | — | `auto` | SSL 模式：`auto`、`require`、`verify-ca`、`verify-full`、`disabled` |
| `--mode` | — | `thin` | Oracle 客户端模式：`thin` 或 `thick` |
| `--async` | — | 关闭 | 使用异步后端 |
| `--named-connection QUALIFIED_NAME` | — | — | 从 Python 模块解析连接 |
| `--conn-param KEY=VALUE` | — | — | 覆盖命名连接的参数，可重复 |

`--ssl` 除非显式传参，否则固定为 `auto`，不读取环境变量；`--mode` 同样默认
`thin`。

解析顺序与 `resolve_connection_config_from_args` 一致：

1. `--named-connection`，以及任意 `--conn-param` 覆盖；
2. 显式连接参数（`--host`、`--port`、`--service`、`--user`、`--password`）；
3. 上面的默认值。

默认值对 `info` 有特殊意义：不带参数调用时每个字段都停在占位值上，因此该命令
只做报告而不连接。只要指定其中任何一个，或设置对应的 `ORACLE_*` 环境变量，
`info` 才会连库。

## info —— 环境与能力报告

```bash
python -m rhosocial.activerecord.backend.impl.oracle info
python -m rhosocial.activerecord.backend.impl.oracle info --version 19.0.0
python -m rhosocial.activerecord.backend.impl.oracle info -v
python -m rhosocial.activerecord.backend.impl.oracle info -vv
python -m rhosocial.activerecord.backend.impl.oracle info -o json
```

`info` 只构造方言类；没有指定连接时，它离线报告能力面。指定连接后，它先按该
服务器的发行版适配，再经现有的 status 内省器读取服务器版本与 `V$PARAMETER`。

专属参数：

| 参数 | 说明 |
|------|------|
| `-o`, `--output {table,json}` | `table`（默认）或 `json`；不提供 CSV 与 TSV |
| `--version VERSION` | 模拟的发行版，如 `19.0.0`；不指定时离线不假定任何版本 |
| `-v`, `--verbose` | 计数；`-v` 展开到组，`-vv` 展开到成员 |
| `--rich-ascii` | 表格边框使用 ASCII 字符 |

`--async` 会被解析器接受，但 `info` 读取命名连接时走的是同步后端。能力面板的
读法、来由词（`reuse`、`override`、`proprietary`）以及 `-vv` 诊断视图，见
[命令行：查看方言支持情况](../cli.md)。

## query —— 执行 SQL

SQL 可以作位置参数 `sql` 传入，也可以用 `-f FILE` 从文件读取；两者都没给且 stdin
不是终端时，从 stdin 读取。

```bash
python -m rhosocial.activerecord.backend.impl.oracle query \
  --host localhost --service XEPDB1 --user system --password secret \
  "SELECT * FROM users"

python -m rhosocial.activerecord.backend.impl.oracle query \
  --named-connection myapp.connections.prod_db "SELECT 1 FROM DUAL"

python -m rhosocial.activerecord.backend.impl.oracle query \
  --service XEPDB1 -f query.sql
```

专属参数：

| 参数 | 说明 |
|------|------|
| `-f`, `--file FILE` | 从文件读取 SQL |
| `--log-level LEVEL` | 日志级别，默认 `INFO` |
| `-o`, `--output {table,json,csv,tsv}` | 输出格式，默认 `table` |
| `--async` | 通过 `AsyncOracleBackend` 执行 |
| `--rich-ascii` | 表格边框使用 ASCII 字符 |

位置参数 SQL 是可选的；既没有 SQL、也没有文件、也没有管道 stdin 时，命令以错误
退出。

## introspect —— 读取数据字典

```bash
python -m rhosocial.activerecord.backend.impl.oracle introspect tables \
  --service XEPDB1 --user system --password secret
python -m rhosocial.activerecord.backend.impl.oracle introspect columns orders -o json
python -m rhosocial.activerecord.backend.impl.oracle introspect packages
```

第一个位置参数是类型，可选的第二个是 `NAME`，其含义取决于类型。本后端提供
二十三个类型，`--help` 按下列顺序打印：

| 类型 | `NAME` | 说明 |
|------|--------|------|
| `tables` | 不接受 | 当前 schema 中的基表 |
| `views` | 可选（视图） | 列出视图，或描述一个视图（含列） |
| `columns` | 必需（表） | 一张表的列 |
| `indexes` | 必需（表） | 一张表的索引，含主键 |
| `foreign-keys` | 必需（表） | 一张表的外键 |
| `constraints` | 必需（表） | 一张表的完整约束声明 |
| `triggers` | 可选（表） | 一张表上的触发器，或 schema 中全部触发器 |
| `partitions` | 必需（表） | 一张表的分区：策略、边界、表空间 |
| `sequences` | 可选（序列） | 连接用户的序列 |
| `synonyms` | 可选（同义词） | 连接用户的私有同义词 |
| `packages` | 不接受 | PL/SQL 包规格及其编译状态 |
| `procedures` | 可选（过程） | 独立过程 |
| `functions` | 可选（函数） | 独立函数 |
| `types` | 可选（类型） | 命名对象类型、嵌套表与 VARRAY |
| `unused-indexes` | 不接受 | 运维读数；被门禁关闭（退出 2） |
| `table-stats` | 不接受 | 运维读数；被门禁关闭（退出 2） |
| `runtime` | 不接受 | 运维读数；被门禁关闭（退出 2） |
| `index-stats` | 不接受 | 运维读数；被门禁关闭（退出 2） |
| `dependencies` | 可选（对象） | 依赖图；被门禁关闭（退出 2） |
| `column-profiles` | 必需（表） | 读 `ALL_TAB_COLUMNS` 的列画像估算 |
| `value-samples` | 必需（表） | 精确的分组取值清单；还需 `--column` |
| `join-coverage` | 必需（左表） | 两列取值域的重叠；被门禁关闭（退出 2） |
| `database` | 不接受 | 服务器版本与 NLS 设置 |

在 Oracle 上有十七个类型可以作答；`packages`、`procedures`、`functions`、`types`、
`synonyms`、`sequences`、`partitions` 是共有 catalogue 词汇之外的 Oracle 家族。
六个运维家族虽然保留在解析器中，但其方言开关在当前所有 Oracle 上都回答 `False`，
因此运行时会以退出码 2 拒绝，而不是返回空清单。

`NAME` 规则在打开连接之前就已校验：必需的名字缺失时退出 1；类型不能使用的名字，
或类型不读取的参数，退出 2。`NAME` 对 `columns`、`indexes`、`foreign-keys`、
`constraints`、`partitions`、`column-profiles`、`value-samples` 是**表名**；对
`join-coverage` 是**左表**；对 `views`、`sequences`、`synonyms`、`procedures`、
`functions`、`types` 是**对象名**。`tables`、`packages`、`database` 以及四个计数
类运维家族不接受名字。

| 参数 | 说明 |
|------|------|
| `--column COLUMN` | `value-samples` 要采样的列，或 `join-coverage` 的左列 |
| `--right-table TABLE` | `join-coverage` 的右表 |
| `--right-column COLUMN` | `join-coverage` 的右列 |
| `--include-system` | 在清单中包含系统表 |
| `-o`, `--output {table,json,csv,tsv}` | 输出格式，默认 `table` |
| `--async` | 通过 `AsyncOracleBackend` 执行 |
| `--rich-ascii` | 表格边框使用 ASCII 字符 |

退出码：运行期失败或对象不存在为 **1**；请求在此处无法完成（本服务器不支持的
类型、类型不能使用的名字、类型不读取的参数）为 **2**。schema 就是连接认证的
用户（`--user`），没有单独的 owner 选项；`PUBLIC` 同义词不会混入私有同义词清单。
各类型从数据字典读取什么，详见
`src/rhosocial/activerecord/backend/impl/oracle/cli/README.md` 与
[数据库内省](../../introspection.md)。

## status —— 服务器配置与状态

```bash
python -m rhosocial.activerecord.backend.impl.oracle status all \
  --host 127.0.0.1 --port 1521 --service XEPDB1 --user system --password secret
python -m rhosocial.activerecord.backend.impl.oracle status tablespaces -o json
```

可选的位置参数是状态类型，默认 `all`：

`all` / `config` / `performance` / `connections` / `storage` / `tablespaces` / `users`

`tablespaces` 与 `users` 是 Oracle 特有的部分，其余沿用共有的状态词汇。`-v` 会为
表格输出增加列。

专属参数：`-o {table,json,csv,tsv}`（默认 `table`）、`-v`、`--rich-ascii`、
`--async`，以及通用连接参数。对 `all` 而言，CSV 与 TSV 请求会渲染为 JSON，因为
概览是嵌套文档而不是记录表。

## partition —— 维护计划与能力矩阵

Oracle 表的分区维护：共有的 `status` / `list` / `plan` / `apply` 动词，加上 Oracle 的
`interval` 与 `reference` 子句预览。

```bash
python -m rhosocial.activerecord.backend.impl.oracle partition status
python -m rhosocial.activerecord.backend.impl.oracle partition list --table events
python -m rhosocial.activerecord.backend.impl.oracle partition plan --table events --op build --key CREATED_AT --definition "p2026_03=DATE '2026-04-01'"
python -m rhosocial.activerecord.backend.impl.oracle partition plan --table events --op table_drop
python -m rhosocial.activerecord.backend.impl.oracle partition apply --table events --op table_drop --yes
python -m rhosocial.activerecord.backend.impl.oracle partition interval --key created_at --interval "1 MONTH" --definition "p0=DATE '2024-01-01'"
```

`build` 是建表时的分区子句（Oracle 至少需要一个 `--definition`），`table_drop` 是整表
删除，`status` 打印操作矩阵。退出码：`0` 有动作、`1` 拒绝、`2` 无动作、`3` 结构上不存在、
`4` 用法错误（含 `apply` 未带 `--yes`）、`5` 执行失败。Oracle 的 DDL 不可事务化，
已应用的链在第一次失败处停止并报告。

现场演练脚本：
`src/rhosocial/activerecord/backend/impl/oracle/examples/partition_cli_regression.ps1`。

## named-expression —— 执行命名表达式

执行核心库命名表达式框架中按 Python 模块限定的可调用表达式。位置参数可以是模块
路径（配合 `--list`），也可以是「模块 + 表达式名」。

```bash
python -m rhosocial.activerecord.backend.impl.oracle named-expression \
  myapp.queries.orders.high_value_pending \
  --service XEPDB1 --param threshold=5000 --param days=7

python -m rhosocial.activerecord.backend.impl.oracle named-expression \
  myapp.queries.orders --list
```

专属参数：`-e` / `--example NAME`、`--param KEY=VALUE`（可重复）、`--describe`、
`--dry-run`、`--list`、`--force`（允许 DML/DDL）、`--explain`、
`--dialect-version VERSION`。它同样接受 `-o`、`--rich-ascii`、`--async` 与通用
连接参数。

## named-procedure —— 执行命名过程

执行命名表达式框架中的 Python 类。它**不是** PL/SQL 存储过程：Oracle 自身的
存储过程应通过 `query` 执行，或通过 `introspect procedures` / `introspect packages`
查看，而不是用这个命令。

```bash
python -m rhosocial.activerecord.backend.impl.oracle named-procedure \
  myapp.procedures.monthly_report --service XEPDB1 \
  --param month=2026-03 --transaction step
```

专属参数：`--param KEY=VALUE`（可重复）、`--describe`、`--dry-run`、`--list`、
`--transaction {auto,step,none}`（`auto` 为默认；`step` 每步提交；`none` 不开事务）。
它同样接受 `-o`、`--rich-ascii`、`--async` 与通用连接参数。

## named-procedure-graph —— 执行命名过程图

把多个命名过程当作 DAG 执行。过程图按限定名查找。

```bash
python -m rhosocial.activerecord.backend.impl.oracle named-procedure-graph \
  myapp.npg.monthly_report --service XEPDB1 \
  --params '{"month": "2026-03"}'
```

专属参数：`--params JSON`（单个 JSON 对象）、`--describe`、`--dry-run`、`--list`、
`--validate`（检查环与未知依赖）、`--waves`（显示波次分解）、
`--format {json,table,text}`、`--trace`（输出执行轨迹）。它同样接受 `-o`、
`--rich-ascii`、`--async` 与通用连接参数。

## named-connection —— 管理命名连接

列出、查看与预览 Python 模块中定义的连接配置。不打开数据库连接，也没有连接参数
或输出格式参数。

```bash
python -m rhosocial.activerecord.backend.impl.oracle named-connection \
  --list myapp.connections
python -m rhosocial.activerecord.backend.impl.oracle named-connection \
  --show myapp.connections.prod_db
python -m rhosocial.activerecord.backend.impl.oracle named-connection \
  --describe myapp.connections.prod_db --param service=XEPDB1
```

参数：`--list`、`--show QUALIFIED_NAME`、`--describe QUALIFIED_NAME`，以及
`--param KEY=VALUE`（可重复）。模块或连接的限定名是位置参数。

## named-migration —— 应用或回滚迁移

执行命名迁移类的 UP 或 DOWN。

```bash
python -m rhosocial.activerecord.backend.impl.oracle named-migration \
  myapp.migrations.v001.CreateUsersTable --service XEPDB1 --direction up

python -m rhosocial.activerecord.backend.impl.oracle named-migration \
  myapp.migrations.v001.CreateUsersTable --service XEPDB1 --direction down
```

专属参数：

| 参数 | 说明 |
|------|------|
| `--direction {up,down}` | 迁移方向，默认 `up` |
| `--record-store PATH_OR_FQN` | JSON 文件或记录存储类；启用依赖检查、重复保护与执行记录 |
| `--dry-run` | 预览而不改动数据库 |
| `--describe` | 查看迁移详情而不执行 |
| `--list` | 列出给定模块中可发现的迁移 |
| `--param KEY=VALUE` | 迁移参数，可重复 |
| `--all` | 按依赖顺序执行模块中所有待执行迁移；需要 `--record-store` |
| `--single-transaction` | 与 `--all` 配合，把整批迁移包在一个事务中，失败时整批回滚 |

`--all` 要求限定名是模块、要求 `--record-store`，且与 `--list`、`--describe` 互斥。
该命令同样接受 `-o`、`--rich-ascii`、`--async` 与通用连接参数。

## 输出格式

接受 `-o` 的 `query`、`introspect`、`status` 与 `named-*` 命令支持：

| 格式 | 说明 | 需要 Rich |
|------|------|-----------|
| `table` | 人类可读的表格，默认格式 | 否——缺少 Rich 时回退为 JSON |
| `json` | JSON 文档 | 否 |
| `csv` | 逗号分隔值 | 否 |
| `tsv` | 制表符分隔值 | 否 |

`info` 只提供 `table` 与 `json`。未安装 Rich 时，请求 `table` 会回退为 JSON，而
不是报错。`--rich-ascii` 把表格边框切换为 ASCII 字符（`+`、`-`、`|`），适用于
无法渲染制表符边框的终端。对 `status all` 而言，CSV 与 TSV 请求会渲染为 JSON。

## 相关文档

- [命令行：查看方言支持情况](../cli.md) —— 能力面、来由词与 `-vv` 诊断视图的读法
- [数据库内省](../../introspection.md) —— 后端从 Oracle 数据字典里读到的内容
- [分区：DDL、建议与内省](../../partition.md) —— 分区词汇与维护建议
- [Oracle 后端的迁移（Migrations）](../migration/README.md) —— Oracle 特有的迁移注意事项
- [项目 README](../../../README.md) —— 安装与快速上手
