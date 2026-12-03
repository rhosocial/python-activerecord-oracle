<!-- docs/zh_CN/returning.md -->
# DML 读回与 RETURNING INTO

Oracle 通过 `<语句> RETURNING <列> INTO <绑定变量>` 交还写入的行。后端执行该语句并
填充输出绑定；受影响的值经由绑定变量返回，而不是结果集。

`RETURNING INTO` 对 INSERT、UPDATE、DELETE 都是即时的，因此只要对应的
`supports_returning_insert/update/delete` 探测为真，方言的 `suggest_dml_returning`
就回答 `RETURNING_INTO`，与主键形状无关：

- 单行 `save()` / `update()` / `delete()` 的 `scope=SINGLE`；
- `bulk_create` 的 `scope=PER_ROW`，因为后端逐行循环执行并为每一行填充绑定。这是
  后端执行方式的属性，不是一条多行语句。

Oracle 没有 `last_insert_id` 回退。没有 `RETURNING INTO` 时回答 `FOLLOW_UP`，其
`follow_up` 字段携带可执行的 `FollowUpReadPlan`（时机、键来源、列范围、行范围与
一致性要求）：

| 操作 | 可用键 | `key_source` | `timing` | `consistency` |
|---|---|---|---|---|
| INSERT | 调用方键 | `PRIMARY_KEY` | `AFTER_WRITE` | `SAME_SESSION` |
| INSERT | 声明的自然键 | `NATURAL_KEY` | `AFTER_WRITE` | `SAME_SESSION` |
| UPDATE | 调用方键 | `PRIMARY_KEY` | `AFTER_WRITE` | `SAME_SESSION` |
| UPDATE | 无调用方键 | `WRITE_PREDICATE` | `AFTER_WRITE` | `SAME_SESSION` |
| DELETE | 调用方键 | `PRIMARY_KEY` | `BEFORE_WRITE` | `SAME_TRANSACTION` |
| DELETE | 无调用方键 | `WRITE_PREDICATE` | `BEFORE_WRITE` | `SAME_TRANSACTION` |

INSERT 若两种键都没有则回答 `NONE`，表示行可写，但生成键读不回来。UPDATE 与 DELETE
总能按写入谓词回查，因此仍回答 `FOLLOW_UP`。INSERT 与 UPDATE 在写入之后回查；DELETE
必须在写入之前回查，因为写入之后行已不存在。映射到视图的模型得到 `writable=False`。

完整决策流程与批量 scope 规则见核心文档
[DML 写回](https://github.com/rhosocial/python-activerecord/blob/main/docs/zh_CN/backend/dml_returning.md)。
