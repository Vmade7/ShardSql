# ShardSQL — 方向二：分片与跨分片查询

一个**纯 Python 标准库**实现的分片查询原型，对应《分布式数据库开发》课程大作业方向二。

- 两种基础分片：`hash` / `range`，外加扩展一：`consistent hash + 100 vnodes`
- 三种跨分片 JOIN：`local` / `broadcast` / `repartition`
- 谓词下推、部分聚合（SUM/COUNT/MIN/MAX/AVG）、传输行数代价模型
- 扩展二：双写 + 背景拷贝 + epoch 切换的在线扩缩容
- 故障注入：kill shard、软分区、旧 epoch 写、迁移中断
- 一条命令跑通、20 条 SQL 与 SQLite 对拍、evidence 目录


---

## 1. 一分钟上手

环境：Python 3.10+，**不需要安装任何第三方包**。

```bash
python run.py --demo          # 标准 demo（约 10–30 秒）
python run.py --demo --fast   # 更小数据，调试用
python run.py --demo --full   # 10 万订单 / 30 万明细（约 1–2 分钟）
```

`--demo` 会自动：起 3 个分片（另起 2 个备用分片）→ 生成数据 → 跑查询 → 20/20 对拍 →
展示 0.75/0.25 应搬 key 比例（规划）→ 在线扩容到 4 分片 → kill 一个分片验证 fail-fast。
输出会写到 `evidence/demo/{command.txt,output.log,meta.txt,result.json}`。

单条查询：

```bash
python run.py --query "SELECT status, COUNT(*) AS n FROM orders GROUP BY status ORDER BY status"
python run.py --query "SELECT c.city, SUM(o.amount) AS total FROM customers c JOIN orders o ON c.customer_id=o.customer_id WHERE o.status='paid' GROUP BY c.city ORDER BY total DESC LIMIT 5"
```

实验：

```bash
python run.py --exp E1     # hash mod 3->4 应搬 key 比例（规划）
python run.py --exp E2     # 一致性哈希 3->4 应搬 key 比例（规划）
python run.py --exp E3     # 热点分布 / 加盐模拟
python run.py --exp E4     # 三种 JOIN 的策略选择
python run.py --exp E5     # kill shard + 重启
python run.py --exp E6     # 迁移中断 + resume
python run.py --exp E7     # 软分区 + 旧 epoch 写
python run.py --exp E8     # 20 条多集对拍 + 3 条有序探针
python run.py --exp E9     # 迁移期间 100 条查询
```

每个实验生成 `evidence/E*/` 四件套。其他参数：

```bash
python run.py --cluster 3 --strategy hash --query "..."
python run.py --cluster 3 --strategy range --query "..."
python run.py --cluster 3 --strategy consistent --query "..."
python run.py --port-base 7201 --demo
python run.py --stop          # 清理异常退出留下的 shard 进程
```

---

## 2. Demo 的 7 段

| 段 | 内容 | 预期输出 |
|---|---|---|
| 1 | 起集群 | `cluster up: 3 shards, epoch=1`，5 个进程、3 个 active |
| 2 | 单表/聚合 | `Scan` / `PartialAggregate`，打印扫描行数 |
| 3 | 三种 JOIN | local / broadcast / repartition，打印 strategy 与 transfer_rows |
| 4 | SQLite 对拍 | `parity: 20/20, order: 3/3` |
| 5 | 再分片比例 | `hash 3->4 ≈ 0.75`；`consistent 3->4 ≈ 0.25` |
| 6 | 在线扩容 | checksum OK；迁移暂停点跑 100 条查询，0 错值 |
| 7 | kill shard | 查询返回 `SHARD_UNAVAILABLE`；重启后恢复 |

> 在线迁移段用一个 `pause_event` 在 50% 处暂停拷贝，保证 100 条查询确实发生在迁移窗口内；
> 这是为了让证据可重复，不是“伪造迁移”。

---

## 3. 架构

![architecture](docs/architecture.png)

- **Coordinator（单进程）**：SQL Parser → Planner/Optimizer → Executor；Catalog/Route；Migration Manager。
- **Shard（N 个进程）**：本地表存储（JSONL）、本地 scan/filter/join/agg、健康检查、迁移接收端。
- **metadata**：`runtime/metadata.json` 是诊断快照（schema/route/epoch/migration），**不参与启动恢复**；route 由 config/data 重建。`runtime/pids.json` 用于 `--stop`。
- **通信**：TCP + JSON lines；每个 RPC 带 `epoch`，旧 epoch 返回 `STALE_ROUTE`。
- **故障模型**：分片宕机 → `SHARD_UNAVAILABLE`，不返回部分结果；Coordinator 单点，不假装高可用。

```text
shardsql/
├── run.py                 # 唯一入口
├── README.md
├── AI_USAGE.md
├── requirements.txt       # 标准库；无第三方依赖
├── schema.json            # 表结构 / 分片键（文档用）
├── src/
│   ├── config.py          # SCHEMA / SHARD_KEYS / Scale / 端口
│   ├── expr.py            # 表达式 AST / 谓词求值 / JSON 序列化
│   ├── parser.py          # SQL 子集 parser
│   ├── storage.py         # 每分片 TableStore / scan / aggregate
│   ├── shard.py           # Shard 进程 + RPC handler
│   ├── client.py          # TCP client / 错误码
│   ├── cluster.py         # 进程管理 / RPC 聚合 / kill / restart
│   ├── route.py           # hash / range / consistent + 100 vnodes
│   ├── cost.py            # 传输行数代价模型
│   ├── engine.py          # 查询执行 / JOIN / 聚合 / 投影 / ORDER BY
│   ├── migrate.py         # 静态 + 在线迁移 / 双写 / 校验 / cleanup
│   ├── data_gen.py        # 确定性数据 / 分片落盘 / SQLite baseline
│   ├── parity.py          # 20 条对拍
│   ├── demo.py            # 7 段 demo + E1–E9
│   └── evidence.py        # evidence 四件套
├── tests/                 # 12 个标准库 unittest
├── data/                  # 运行时数据（生成）
├── evidence/              # E1–E9 + demo
└── docs/                  # architecture.png / iface.md / experiments.md / defense.md
```

---

## 4. SQL 子集

支持：

```sql
SELECT <items> FROM <table> [alias]
  [ [INNER] JOIN <table> [alias] ON <col> = <col> ]
  [WHERE <predicate>]
  [GROUP BY <col>, ...]
  [ORDER BY <col|alias> [ASC|DESC], ...]
  [LIMIT <int>]
```

- `items`：`*`、列、`COUNT(*)`、`COUNT(col)`、`SUM/MIN/MAX/AVG(col)`、`AS alias`
- `WHERE`：`= <> < <= > >=`、`AND/OR`、括号、`IN (...)`
- **不支持**：子查询、HAVING、LEFT/RIGHT/FULL JOIN、DISTINCT、UNION、窗口函数、UPDATE/DELETE/INSERT
- 数据用 `src/data_gen.py` 生成；如果要导入自己的数据，写 CSV → 转换成同样的 dict 行即可

不支持语法会返回 `UNSUPPORTED` / `SQL_PARSE_ERROR`，不会静默忽略。

---

## 5. 分片与 JOIN

### 分片

| 策略 | 实现 | 3→4 应搬 key 比例 |
|---|---|---|
| `hash` | `sha1(key) % N` | ≈ 0.75 |
| `range` | 有序边界 + `bisect` | 取决于边界 |
| `consistent` | 100 vnodes/shard + 环 + `bisect` | ≈ 0.25 |

- 稳定哈希用 `sha1`，不用 Python `hash()`（受 `PYTHONHASHSEED` 影响，不可复现）。
- `epoch` 是路由版本：任何分片映射变化 +1；写请求带 epoch，旧 epoch 被 shard 拒绝。

### JOIN 策略

| 策略 | 条件 | 传输行数（计入 transfer_rows） |
|---|---|---|
| `local` | 两边按同一 join key 分片 | 只计结果行 `R_result` |
| `broadcast` | 小表 ≤ 20k 且 ≤ 大表 25% | `N × R_small + R_result` |
| `repartition` | 任意等值 join | `R_left + R_right + R_result` |
| `coordinator` | 兜底（当前不会被选中） | 同 repartition，但单进程；与 repartition 同价且 tie-break 最后 |

- 代价模型只算**传输行数**，不算字节/CPU/RTT；`scan_rows` 与 `transfer_rows` 分开记录。
- 广播有“小表”保护：不会把 10 万行的表硬广播。
- `NULL` join key 不匹配；只支持 INNER JOIN。

### 聚合

- 单表聚合走 **partial + final**：shard 出 `count/sum/min/max/(sum,count)`，coordinator 合并。
- JOIN 后的聚合在 coordinator 做 final；报告里注明这个边界。
- `COUNT(*)` 计行；`COUNT(col)/SUM/AVG` 忽略 NULL；空组 `SUM=NULL, COUNT=0`；AVG 用 `sum/count`。

---

## 6. 在线扩缩容

`src/migrate.py` 的状态机：

```text
STEADY -> DUAL_WRITE -> COPY -> CATCH_UP -> CUTOVER -> CLEANUP -> STEADY
                              ^                |
                              +---- PAUSED <---+ (resume)
```

- 写：先旧 shard，再写新 shard；新 shard 失败可 PAUSED，旧数据仍完整。
- 读：CUTOVER 前一直走旧 epoch；旧数据因双写保持完整。
- 切路由：Coordinator 进程内替换 route 并 `set_epoch`；`epoch+1`；旧 epoch 写返回 `STALE_ROUTE`。
- 断点/元数据：`migration.json` 用 `.tmp + os.replace` 原子写；`metadata.json` 是诊断快照，不驱动切路由。
- 校验：按新路由分桶、按主键去重、逐表 sha256 对比；不一致不允许 CUTOVER。
- 断点：`migration.json` 记录 table/shard/offset/moved；E6 演示 50% 中断后 resume。
- 清理：CUTOVER 后删除旧 shard 上“已迁走”的行；`cleanup_rows` 会打印。

---

## 7. 实验与证据

| 编号 | 命令 | 期望 |
|---|---|---|
| E1 | `python run.py --exp E1` | hash 3→4 应搬 key 比例 ≈ 0.75（规划，不落盘） |
| E2 | `python run.py --exp E2` | consistent 3→4 应搬 key 比例 ≈ 0.25（规划，不落盘） |
| E3 | `python run.py --exp E3` | 热点 baseline max/avg ≈1.56，加盐 ≈1.28（模拟） |
| E4 | `python run.py --exp E4` | local / broadcast / repartition 三种策略 + model-level flip |
| E5 | `python run.py --exp E5` | kill shard → `SHARD_UNAVAILABLE`；重启恢复 |
| E6 | `python run.py --exp E6` | 50% 中断 → resume → checksum OK |
| E7 | `python run.py --exp E7` | 软分区 → `SHARD_UNAVAILABLE`；旧 epoch → `STALE_ROUTE` |
| E8 | `python run.py --exp E8` | 20/20 SQLite 多集对拍 + 3/3 有序探针 |
| E9 | `python run.py --exp E9` | 迁移期间 100 条查询，0 错值 |

每个实验目录：

```text
evidence/E1/
├── command.txt
├── output.log
├── meta.txt
└── result.json
```

> E3 是“热点分布 + 加盐模拟”，没有把 salting 接进查询路由；报告里要如实写这个边界。
> E4 是三种 JOIN 的代表性策略选择，不是完整的“小表行数扫描临界点”实验。

---

## 8. 代码量

```bash
wc -l run.py src/*.py tests/*.py
```

约 3,000 行（含测试）；课程要求 2 人 ≥1,400 行，余量充足。

## 9. 测试

```bash
python -m unittest discover -s tests -v
# 或
python -m pytest tests/ -q
```

12 个用例覆盖：表达式/谓词、parser、路由、代价、存储。

---

## 10. 已知边界（报告 2.6 要写）

1. 不做副本/共识；一个 shard 挂了，涉及它的查询直接失败，不自动切主。
2. 不做跨分片事务/2PC、不做全局快照隔离；查询只保证单路由 epoch 内的一致读。
3. 只支持一个 INNER JOIN；不支持子查询、HAVING、LEFT JOIN、DISTINCT。
4. Coordinator 是单点；metadata 单文件；没有高可用。
5. 代价模型只算传输行数，统计信息很粗（选择率固定 0.5/IN 长度）。
6. E3 的 salting 是分布模拟，未接入查询路由；E4 未做完整临界点扫描。
7. 预写日志/持久化是 JSONL append + flush，不是 fsync 级别；kill -9 可能丢最后一条未 flush 的写。
8. E1/E2 是“应搬 key”的规划比例；物理搬迁与 checksum 只在 E6/E9。
9. 20 条对拍按行多重集比较，ORDER BY 顺序另由 3 条有序探针覆盖；ORDER BY 非投影列仍是边界。
10. `coordinator` JOIN 兜底与 repartition 同价且 tie-break 最后，当前不会被选中，是保留调试分支。

---

## 11. AI 使用

见 `AI_USAGE.md`。核心协议/状态机、实验设计、结论必须由组员自己理解并能当场修改；
答辩前请把 `src/engine.py`、`src/migrate.py`、`src/shard.py` 的关键函数逐段过一遍。
