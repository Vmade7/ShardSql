# AI 使用明细（AI_USAGE）

> 对应《分布式数据库开发课程大作业说明（2026 修订）》第七条，并与报告附录 C 表 C-1 的 7 行一一对应。
>
> 记录原则：只记录**影响代码、实验或报告结论**的使用；查语法、看报错含义这类一次性使用合并在本文件第 3 节。
> 凡是“采纳”的 AI 输出，都必须在第 2 节写清验证方式；无法验证的内容不进入代码、报告或结论。

## 1. 使用工具

- 工具：DeepSeek Harness / `deepseek-flash`
- 时间：2026-12
- 使用方式：对话式辅助；AI 输出由组员阅读、修改、运行后再决定是否采纳。

## 2. 逐条记录（与报告附录 C 一致）

> 下表 7 条均使用 **DeepSeek Harness / `deepseek-flash`**；工具版本不再逐行重复。

| 序号 | 使用环节 | 输入摘要 | AI 给出的内容 | 是否采纳 | 组员如何验证 | 对应文件 / 证据 |
|---|---|---|---|---|---|---|
| 1 | 工程脚手架、目录拆分、`run.py` CLI | “方向二，1 Coordinator + N Shard，标准库，一条命令 demo” | `run.py` 参数骨架、`src/` 模块拆分、demo 流程顺序 | 采纳 | 干净环境执行 `python run.py --demo --fast`，退出码 0；`python -m unittest discover -s tests -v` 12 项通过；确认无第三方依赖 | `run.py`、`src/config.py`、`src/cluster.py`；`evidence/E1–E9` |
| 2 | SQL parser / AST / 对拍脚本初版 | 冻结的 SELECT 子集、JOIN/GROUP BY/ORDER BY/LIMIT 示例 | `parser.py`、`expr.py`、20 条对拍列表的初版 | 采纳 | `tests/test_parser.py`、`tests/test_expr.py` 通过；`--exp E8` 输出 `parity 20/20 order 3/3`；非法语法返回 `UNSUPPORTED` | `src/parser.py`、`src/expr.py`、`src/parity.py`；`evidence/E8/` |
| 3 | 存储、路由、代价模型初版 | schema、分片键、三种分片策略、传输行数公式 | `storage.py`、`route.py`、`cost.py` 的初版；hash/range/consistent 与代价公式 | 部分采纳：保留结构；路由环、广播保护阈值、tie-break 由组员改过 | `tests/test_route.py`、`tests/test_cost.py` 通过；10k key 路由一致；`--exp E1/E2` 规划比例 0.7522/0.2622；`--exp E4` 在 5k 选 broadcast、10k 选 repartition | `src/storage.py`、`src/route.py`、`src/cost.py`；`evidence/E1`、`E2`、`E4` |
| 4 | 迁移状态机、checksum、断点恢复 | 双写、背景拷贝、CUTOVER、resume、主键去重 | `MigrationManager` 状态机与 checksum 去重初版 | 部分采纳：CUTOVER 的“进程内切 route + set_epoch”、`migration.json` 原子写、`metadata.json` 诊断快照由组员修正 | `--exp E6`：25,302 行中断后 resume，5 张表 checksum 全 OK；`--exp E9`：迁移期间 100 条查询、0 错误、moved=38,064；`tests` 全通过 | `src/migrate.py`；`migration.json`、`metadata.json`；`evidence/E6`、`E9` |
| 5 | 测试数据生成、SQLite 基线、README 命令 | 5 张表、固定种子、热点 key、SQLite 对拍 | 生成器、SQLite 导入、README 命令初版 | 采纳 | 固定种子 20261026；重跑后标准规模为 2,000/12,000/30,000/500/6,000；E3 baseline 1.56、加盐 1.28；README 命令逐条执行 | `src/data_gen.py`、`README.md`；`evidence/E3`、`E8` |
| 6 | 代码审查与一致性纠错 | 让 AI 找迁移、对拍、表宽、文档与代码不一致的问题 | bug 列表与修改建议：LIMIT 并列、checksum 重复行、metadata 写法、E1/E2 口径、`os.replace` 表述、表宽 | 采纳（逐条人工判断后修改） | T4 由 19/20 修到 20/20；checksum 按主键去重后全 OK；`--demo --fast`、`--exp E1–E9` 全部重跑；报告与 README 的旧说法已删除 | 本次提交；`evidence/E1–E9` |
| 7 | 报告结构、图表与文字整理 | 模板、章节要求、实验数据、图注/表题规则 | 章节草稿、图表绘制脚本、图注/表题精简建议 | 采纳（经人工改写与核对，不作为“实验结论”来源） | 每个数字对照 `metrics.json` / `evidence/E1–E9`；10 幅图逐张检查箭头与连接；图注在图下、表题在表上；模板项逐条核对 | `ShardSQL初稿_图优化.docx`、`.report_build/figs/`；`evidence/` |

## 3. 一次性使用（合并记录）

| 工具 | 用途 | 是否采纳 | 验证方式 |
|---|---|---|---|
| DeepSeek Harness / `deepseek-flash` | 查询 Python 语法、库函数用法、报错含义；让 AI 解释一段报错的可能原因 | 仅作提示，不直接复制代码或结论 | `python -m py_compile`、`unittest`、实际运行；能复现的报错才改，不把“AI 说对”当验证 |

## 4. 未采纳 / 被纠正的 AI 说法

这一节是作者复核的证据，不是“AI 免责声明”。以下说法都曾在对话中出现过，但**没有**进入最终报告或代码：

| AI 说法 | 为什么不采纳 | 最终写法 / 做法 |
|---|---|---|
| “E1/E2 是 3→4 的物理迁移比例” | `demo.ratio_for()` 只比较新旧 `shard_for`，没有搬数据 | 改称“应搬 key 的规划比例”；物理搬迁只在 E6/E9 |
| “CUTOVER 用 `metadata.tmp + os.replace` 原子切路由” | 实际切路由是 Coordinator 进程内替换 route + `set_epoch`；`.tmp + os.replace` 只用于 `migration.json` 断点/`metadata.json` 快照 | 报告 2.1.2、2.5、3.2.5、README 全部改正 |
| “`coordinator` 是第四种 JOIN 策略” | 它与 repartition 同价，tie-break 排最后，当前不会被选中 | 保留为手动调试分支；报告 2.6 L7、3.4 明确写“不计入三种策略” |
| “20/20 对拍已经覆盖 ORDER BY” | `run_parity()` 排序后比较行多重集，顺序错误会被掩盖 | 增加 3 条有序探针，E8 输出 `order 3/3`；报告 4.6 写清“非投影列排序仍是边界” |
| “E3 的 max/avg 应 ≥3” | N=3、30% 热点的理论上限约 1.6，实测 1.56 才是对的 | 报告按 1.56→1.28 写，并说明设计阈值写错 |
| “`Route.save/load` 负责持久化路由，启动时从 metadata 恢复” | 代码没有用它们恢复；路由由 config/data 重建 | 新增 `write_metadata()` 写诊断快照；删除未调用的 `Route.save/load`；README 明确“不参与启动恢复” |

## 5. 与报告结论相关的边界

- AI 没有生成“实验结论”；所有数字来自 `evidence/E1–E9` 的 `output.log` / `result.json`。
- AI 没有代替组员做破坏实验；E5/E6/E7/E9 的注入动作、判定标准、结果判读由组员执行并复核。
- AI 辅助了报告草稿和图表脚本，但**报告中的口径修正**（E1/E2 规划 vs 物理、metadata 诊断快照、coordinator 死分支、ORDER BY 盲区）是组员核对代码后改的。
- 答辩时若无法解释某段代码或某个数字，应按课程规定不计入本人完成部分；不要背本文件。

## 6. 答辩前自测

详细问题与答题要点见 `docs/defense.md`。最低要求：

- [ ] 能画出 SQL → parser → optimizer → shard → merge 的完整路径，并指出对应函数
- [ ] 能解释 hash / range / consistent 三种路由，以及 3→4 的 0.75/0.25 是怎么来的
- [ ] 能写出 local / broadcast / repartition 的传输行数公式，解释 7.5k 保护阈值与 15k 公式交叉点的区别
- [ ] 能解释 epoch/fencing、`STALE_ROUTE`、`SHARD_UNAVAILABLE` 的触发条件
- [ ] 能解释 E6 的 resume 为什么用 checksum 而不是 moved 计数器
- [ ] 能主动说出 E1/E2 是规划比例、20/20 是多集对拍、coordinator 兜底不可达
- [ ] 能当场把广播阈值从 20k 改成 5k 并重跑一条查询

## 7. 声明

本仓库初版由 AI 辅助生成，组员已逐段阅读、修改、运行验证。核心协议与状态机的设计意图、破坏实验的设计与判读、实验结论由组员负责；AI 输出不是“本人完成”的替代品。
