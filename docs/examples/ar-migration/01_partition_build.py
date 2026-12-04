# docs/examples/ar-migration/01_partition_build.py
"""Oracle 专属 AR 迁移举例：建表分区建议（离线 dry-run 渲染）。

无需真实数据库连接：只构造 ``OracleDialect`` 与一个 ``PartitionRequest``，调用
``suggest_partition_build`` 得到表达式链，再用 ``expr.to_sql()[0]`` 渲染 SQL。
覆盖 RANGE / LIST / HASH / INTERVAL / REFERENCE 全部 5 个取值，并展示被拒绝时的 tri-state 返回。
"""

from __future__ import annotations

import dataclasses
from datetime import date

from rhosocial.activerecord.backend.expression import Column
from rhosocial.activerecord.backend.impl.oracle.functions import numtoyminterval
from rhosocial.activerecord.backend.impl.oracle.dialect import OracleDialect
from rhosocial.activerecord.backend.impl.oracle.expression.query_parts.partition import (
    PartitionDefinitionExpression,
    OraclePartitionMaxValue,
    OraclePartitionValue,
)
from rhosocial.activerecord.backend.suggestion import PartitionRequest


def _strategy(dialect, word):
    """策略子句：core 的 RANGE/LIST/HASH 用表达式节点，Oracle 专有词用词本身。"""
    from rhosocial.activerecord.backend.expression.statements import (
        PartitionByHashClause,
        PartitionByListClause,
        PartitionByRangeClause,
    )

    keys = [Column(dialect, "ID")]
    return {
        "RANGE": PartitionByRangeClause(dialect, keys),
        "LIST": PartitionByListClause(dialect, keys),
        "HASH": PartitionByHashClause(dialect, keys),
    }.get(word, word)


def _range(dialect, name, bound):
    """一个 RANGE 分区定义：``PARTITION name VALUES LESS THAN (bound)``。"""
    return PartitionDefinitionExpression(
        dialect, name=name, less_than=[OraclePartitionValue(dialect, bound)]
    )


def _list(dialect, name, *values):
    """一个 LIST 分区定义：``PARTITION name VALUES IN (values)``。"""
    return PartitionDefinitionExpression(
        dialect, name=name, in_values=[OraclePartitionValue(dialect, value) for value in values]
    )


def main():
    dialect = OracleDialect(version=(23, 1, 0))

    # INTERVAL 的区间表达式与 REFERENCE 的外键名没有专用字段，
    # 分别承载在 request 的 ``partitions`` 与 ``source`` 上。
    interval_request = dataclasses.replace(
        PartitionRequest.for_build(
            _strategy(dialect, "INTERVAL"),
            keys=[Column(dialect, "CREATED_AT")],
            definitions=[_range(dialect, "P_INITIAL", date(2026, 1, 1))],
        ),
        partitions=(numtoyminterval(dialect, 1, "MONTH"),),
    )
    reference_request = dataclasses.replace(
        # REFERENCE 没有自己的分区键，只声明 strategy 一项。
        PartitionRequest.for_build(_strategy(dialect, "REFERENCE"), requested=("strategy",)),
        source="FK_PARENT",
    )

    scenarios = [
        (
            "RANGE - 按 ID 数值区间分区，末尾 MAXVALUE 兜底",
            PartitionRequest.for_build(
                _strategy(dialect, "RANGE"),
                keys=[Column(dialect, "ID")],
                definitions=[
                    _range(dialect, "P1", 100),
                    _range(dialect, "P2", 200),
                    PartitionDefinitionExpression(
                        dialect, name="PMAX", less_than=[OraclePartitionMaxValue(dialect)]
                    ),
                ],
            ),
        ),
        (
            "LIST - 按 STATUS 值列表分区",
            PartitionRequest.for_build(
                _strategy(dialect, "LIST"),
                keys=[Column(dialect, "STATUS")],
                definitions=[
                    _list(dialect, "P_ACTIVE", "ACTIVE", "PENDING"),
                    _list(dialect, "P_CLOSED", "CLOSED"),
                ],
            ),
        ),
        (
            "HASH - 按 ID 哈希分 4 个区",
            PartitionRequest.for_build(
                _strategy(dialect, "HASH"), keys=[Column(dialect, "ID")], count=4
            ),
        ),
        (
            "INTERVAL - 按 CREATED_AT 月度自动扩展（interval 用类型化函数节点）",
            interval_request,
        ),
        (
            "REFERENCE - 经外键约束继承父表分区（无自己的分区键）",
            reference_request,
        ),
        (
            "拒绝 - 未知策略 SPATIAL（tri-state: False）",
            PartitionRequest.for_build("SPATIAL", keys=[Column(dialect, "ID")]),
        ),
        (
            "拒绝 - RANGE 缺少 definitions（tri-state: False）",
            PartitionRequest.for_build(_strategy(dialect, "RANGE"), keys=[Column(dialect, "ID")]),
        ),
    ]

    for index, (description, request) in enumerate(scenarios, 1):
        print(f"[{index:02d}] {description}")
        operations = dialect.suggest_partition_build(request).operations
        if operations is False:
            print("    (declined -> operations is False: 该策略/请求无可建分区子句)")
        elif operations is None:
            print("    (operations is None: 无需构造)")
        else:
            for expr in operations:
                print("    " + expr.to_sql()[0])
        print()


if __name__ == "__main__":
    main()
