<!-- docs/zh_CN/README.md -->
# rhosocial-activerecord-oracle — 文档（中文）

本目录包含 Oracle 后端文档的中文版本。有关安装与快速上手，请参见[项目 README](../../README.md)。

## 目录

- [CLI 用法](cli/README.md) — 九个子命令、连接参数、内省类型与输出格式。
- [迁移（Migrations）](migration/README.md) — Oracle 特有的迁移注意事项（迁移系统本身见核心章节）。
- [数据库内省](../introspection.md) — 读取 Oracle schema 元数据。
- [EXPLAIN 与执行计划分析](explain.md) — 类型化的 `PLAN_TABLE` 结果及其索引使用结论。
- [日期/时间表达式](../datetime-expressions.md) — Oracle 日期/时间处理。
- [分区与分区维护](../partition.md) — 分区表与维护操作。
- [DML 读回与 RETURNING INTO](returning.md) — INSERT、UPDATE、DELETE 如何取得写入的行，以及回退读取的时机。

有关主框架文档，请访问[核心文档](https://github.com/rhosocial/python-activerecord/tree/main/docs)。
