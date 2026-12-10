# 接口与数据结构（iface.md）

## 表结构

见 `schema.json` / `src/config.py`。分片键：

| 表 | 分片键 | 说明 |
|---|---|---|
| customers | customer_id | 与 orders 共置 |
| orders | customer_id | local join 用 |
| order_items | order_id | 与 orders 不共置，强制 repartition |
| products | product_id | 小表，broadcast |
| events | customer_id | 热点实验 |

## RPC

所有请求/响应都是 JSON lines，一行一个。请求带 `epoch`；旧 epoch 返回 `STALE_ROUTE`。

```json
{"op":"scan","table":"orders","alias":"o","predicates":[],"epoch":1}
{"op":"aggregate","table":"orders","alias":"o","group_by":[{"table":"o","name":"status"}],
 "aggs":[{"func":"COUNT","arg":null,"alias":"n"}],"predicates":[],"epoch":1}
{"op":"join_local","left_table":"customers","right_table":"orders",
 "left_alias":"c","right_alias":"o","left_col":"customer_id","right_col":"customer_id",
 "left_predicates":[],"right_predicates":[],"epoch":1}
{"op":"join_broadcast","table":"order_items","alias":"oi",
 "broadcast_rows":[{"p.product_id":"p1","p.category":"books"}],
 "broadcast_alias":"p","local_col":"product_id","broadcast_col":"product_id",
 "predicates":[],"epoch":1}
{"op":"join_bucket","left_rows":[],"right_rows":[],"left_col":"o.order_id",
 "right_col":"oi.order_id","epoch":1}
{"op":"put","table":"orders","row":{...},"epoch":1}
{"op":"put_many","table":"orders","rows":[...],"epoch":1}
{"op":"delete","table":"orders","pk":"o1","epoch":1}
{"op":"checksum","table":"orders","epoch":1}
{"op":"all_rows","table":"orders","epoch":1}
{"op":"set_epoch","epoch":2}
```

## 错误码

| 错误码 | 含义 | 客户端动作 |
|---|---|---|
| `SHARD_UNAVAILABLE` | 目标 shard DOWN / 连接失败 | 重试/等恢复；不返回部分结果 |
| `STALE_ROUTE` | 请求 epoch 与 shard 当前 epoch 不一致 | 刷新路由，换 epoch 重试 |
| `MIGRATION_BUSY` | 迁移切 epoch 窗口 | 短暂重试 |
| `SQL_PARSE_ERROR` | 语法错误 | 修 SQL |
| `UNSUPPORTED` | 子查询/LEFT JOIN/DISTINCT 等 | 改写 |
| `TIMEOUT` | RPC 超时/分区 | 重试或报错 |

## 迁移状态

`runtime/migration.json`：

```json
{"table_idx": 2, "shard": 1, "offset": 4000, "moved": 12000,
 "done": false, "started_at": 1700000000.0}
```

`metadata.json` 保存 route（strategy/n/epoch/ranges/ring）；`pids.json` 用于 `run.py --stop`。
