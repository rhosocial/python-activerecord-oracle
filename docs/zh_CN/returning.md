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
`follow_up` 字段携带可执行的 `FollowUpReadPlan`（时机、键来源、列范围、行范围、事务
要求与锁）：

| 操作 | 可用键 | `key_source` | `timing` | `consistency` | `lock` |
|---|---|---|---|---|---|
| INSERT | 调用方键 | `PRIMARY_KEY` | `AFTER_WRITE` | `SAME_TRANSACTION` | `NONE` |
| INSERT | 声明的自然键 | `NATURAL_KEY` | `AFTER_WRITE` | `SAME_TRANSACTION` | `NONE` |
| UPDATE | 调用方键 | `PRIMARY_KEY` | `AFTER_WRITE` | `SAME_TRANSACTION` | `NONE` |
| UPDATE | 无调用方键 | `WRITE_PREDICATE` | `AFTER_WRITE` | `SAME_TRANSACTION` | `NONE` |
| DELETE | 调用方键 | `PRIMARY_KEY` | `BEFORE_WRITE` | `SAME_TRANSACTION` | `ROW` |
| DELETE | 无调用方键 | `WRITE_PREDICATE` | `BEFORE_WRITE` | `SAME_TRANSACTION` | `ROW` |

回查一律在写入的同一事务中执行，因此能读到写入产生的那一版。INSERT 与 UPDATE 在写入
之后回查，此时写入自身会持有该行直到提交。DELETE 必须在写入之前回查，因为写入之后行已
不存在；预读会加行锁，避免其它事务在读与删之间替换该行。Oracle 的 UPDATE/DELETE 没有
`NOWAIT`，且 `FOR UPDATE NOWAIT` 遇到忙碌行会报 ORA-00054，因此预读选择等待而非失败。
加锁的读取不带行数限制，因为 Oracle 不允许 `FOR UPDATE` 与行数限制组合（ORA-02014）。

23ai 之前方言不报告 `FOR UPDATE` 能力：Oracle 18c 与 21c 会以 ORA-02014 拒绝查询 API
为 `one()` 生成的带行数限制的形式。此时需要预读的 DELETE 回答 `NONE`（`writable` 仍为
真），并给出原因与替代方案，而不是把未加锁的读取当作稳定读。单行 DELETE 仍使用
`RETURNING INTO`。

INSERT 若两种键都没有则回答 `NONE`，表示行可写，但生成键读不回来。UPDATE 与 DELETE
总能按写入谓词回查，因此仍回答 `FOLLOW_UP`。映射到视图的模型得到 `writable=False`。

多行 `RETURNING INTO` 本身合法，但不会为每一行产出一条结果：每个输出绑定都以单个行内的
列表返回。零行语句的输出绑定是空列表，而不是绑定的初始值。因此批量 DELETE 选择预读，
而不是声称一个无法填充的逐行返回。

完整决策流程与批量 scope 规则见核心文档
[DML 写回](https://github.com/rhosocial/python-activerecord/blob/main/docs/zh_CN/backend/dml_returning.md)。
