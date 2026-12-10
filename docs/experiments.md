# 实验命令与预期（experiments.md）

所有实验从仓库根目录执行；固定种子 `20261026`；每项重复 3 次取中位数（本原型输出为单次示例）。

| 编号 | 命令 | 预期 |
|---|---|---|
| E1 | `python run.py --exp E1` | `hash mod 3->4` 迁移比例 0.75±0.05 |
| E2 | `python run.py --exp E2` | `consistent 3->4` 迁移比例 0.25±0.05 |
| E3 | `python run.py --exp E3` | baseline max/avg ≈1.56；加盐 ≈1.28（分布模拟） |
| E4 | `python run.py --exp E4` | 三种策略各一条 + model-level 策略翻转（10→20k） |
| E5 | `python run.py --exp E5` | kill shard → `SHARD_UNAVAILABLE`；重启后 count 恢复 |
| E6 | `python run.py --exp E6` | 50% 中断 → resume → 全表 checksum OK |
| E7 | `python run.py --exp E7` | 软分区 → `SHARD_UNAVAILABLE`；旧 epoch → `STALE_ROUTE` |
| E8 | `python run.py --exp E8` | 20/20 SQLite 对拍 |
| E9 | `python run.py --exp E9` | 迁移期间 100 条查询，0 错值 |

## 证据格式

```text
evidence/E1/
├── command.txt      # 执行的命令
├── output.log       # 原始 stdout
├── meta.txt         # 时间、Python、平台、cwd、seed
└── result.json      # exit / elapsed / experiment
```

## 注意

- E3 目前是“分布模拟 + 加盐模拟”，没有把 salt 接进查询路由；报告 2.6 要写这个边界。
- E4 是三种 JOIN 的代表性策略选择，不是完整的“小表行数扫描临界点”实验；如果要补临界点，
  用 `products` 的子集/扩表或直接对 `choose_join` 做参数扫描。
- E6 的中断是 `MigrationInterrupted`（50% 处主动停），不是 OS kill；报告里如实写。
