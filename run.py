#!/usr/bin/env python3
"""ShardSQL entry point.

  python run.py --demo
  python run.py --demo --full
  python run.py --query "SELECT ..."
  python run.py --exp E4
  python run.py --cluster 3 --strategy consistent --query "..."
"""

from __future__ import annotations

import argparse
import json
import os
import signal
import sys
import time

from src.config import DEMO_SCALE, FULL_SCALE, runtime_dir
from src.demo import prepare, run_demo, run_exp
from src.evidence import Evidence


def _stop() -> int:
    path = os.path.join(runtime_dir(), "pids.json")
    if not os.path.exists(path):
        print("no runtime/pids.json; nothing to stop")
        return 0
    with open(path, "r", encoding="utf-8") as f:
        pids = json.load(f)
    for sid, pid in pids.items():
        try:
            os.kill(int(pid), signal.SIGTERM)
        except ProcessLookupError:
            pass
    time.sleep(0.3)
    for sid, pid in pids.items():
        try:
            os.kill(int(pid), 0)
            os.kill(int(pid), signal.SIGKILL)
        except ProcessLookupError:
            pass
    try:
        os.remove(path)
    except OSError:
        pass
    print(f"stopped {len(pids)} shard process(es)")
    return 0


def main() -> int:
    ap = argparse.ArgumentParser(description="ShardSQL: sharded query prototype")
    ap.add_argument("--demo", action="store_true", help="run the 7-stage demo")
    ap.add_argument("--full", action="store_true", help="use the full 100k/300k scale")
    ap.add_argument("--fast", action="store_true", help="use a smaller scale")
    ap.add_argument("--query", type=str, default="", help="run one SQL query")
    ap.add_argument("--exp", type=str, default="", help="run experiment E1..E9")
    ap.add_argument("--cluster", type=int, default=3, help="active shard count")
    ap.add_argument("--strategy", type=str, default="hash", choices=["hash", "range", "consistent"])
    ap.add_argument("--port-base", type=int, default=7101)
    ap.add_argument("--stop", action="store_true", help="stop shard processes from runtime/pids.json")
    args = ap.parse_args()

    if args.stop:
        return _stop()
    scale = FULL_SCALE if args.full else DEMO_SCALE
    if args.fast:
        from src.config import Scale
        scale = Scale(customers=500, orders=3000, order_items=6000, products=200, events=1000)

    if args.demo:
        with Evidence("demo", " ".join(sys.argv)) as ev:
            code = run_demo(scale, port_base=args.port_base)
            ev.result({"exit": code})
            return code
    if args.exp:
        name = args.exp.upper()
        with Evidence(name, " ".join(sys.argv)) as ev:
            code = run_exp(name, scale, port_base=args.port_base)
            ev.result({"exit": code, "experiment": name})
            return code
    if args.query:
        cluster = None
        try:
            cluster, engine, data, route, keys = prepare(
                scale, args.strategy, max(1, args.cluster), max(args.cluster + 2, 5),
                args.port_base)
            r = engine.execute(args.query)
            print("PLAN:")
            for line in r.plan:
                print("  " + line)
            print("METRICS:", json.dumps(r.metrics, ensure_ascii=False))
            print("ROWS:")
            print(json.dumps(r.rows, ensure_ascii=False, indent=2, default=str))
            return 0
        finally:
            if cluster is not None:
                cluster.stop()
    ap.print_help()
    return 2


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except KeyboardInterrupt:
        print("\ninterrupted", file=sys.stderr)
        raise SystemExit(130)
