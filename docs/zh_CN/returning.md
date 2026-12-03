<!-- docs/zh_CN/returning.md -->
# 插入读回与 RETURNING INTO

Oracle 通过 `INSERT ... RETURNING <列> INTO <绑定变量>` 交还写入的行。后端执行该行并
填充输出绑定；插入值经由绑定变量返回，而不是结果集。

方言的 `suggest_dml_returning` 对表回答 `RETURNING_INTO`：

- 单行 `save()` 的 `scope=SINGLE`；
- `bulk_create` 的 `scope=PER_ROW`，因为后端逐行循环执行并为每一行填充绑定。这是
  后端执行方式的属性，不是一条多行语句。

Oracle 没有 `last_insert_id` 回退。没有 `RETURNING INTO` 时，自然键或调用方键会得到
`FOLLOW_UP`（同事务回查）；否则为 `NONE`，表示行可写，但生成键读不回来。映射到视图
的模型得到 `writable=False`。

完整决策流程与批量 scope 规则见核心文档
[DML 写回](https://github.com/rhosocial/python-activerecord/blob/main/docs/zh_CN/backend/dml_returning.md)。
