# evidence/

每个实验一个目录，四件套：

```text
E1/
├── command.txt      # 可复制执行的命令
├── output.log       # 原始 stdout（注入前 / 注入 / 恢复）
├── meta.txt         # 时间、Python、平台、cwd、seed
└── result.json      # exit / elapsed / experiment
```

重新生成：

```bash
python run.py --exp E1
python run.py --exp E8
python run.py --demo
```

当前 `E1/` 与 `demo/` 是示例输出；提交前请用自己的机器重跑，保留时间戳与机器信息。
