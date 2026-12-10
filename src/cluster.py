"""Cluster process management and coordinator-side RPC helpers."""

from __future__ import annotations

import os
import json
import subprocess
import sys
import time
from typing import Any

from .client import ShardClient, ShardError, ShardUnavailable
from .route import Route
from .config import SHARD_KEYS


class Cluster:
    def __init__(self, runtime_dir: str, route: Route, n_total: int = 5,
                 port_base: int = 7101):
        self.runtime_dir = runtime_dir
        self.route = route
        self.n_total = n_total
        self.port_base = port_base
        self.procs: dict[int, subprocess.Popen] = {}
        self.clients: dict[int, ShardClient] = {}
        self.down: set[int] = set()
        self.pid_file = os.path.join(runtime_dir, "pids.json")
        self.pids: dict[int, int] = {}
        os.makedirs(runtime_dir, exist_ok=True)

    def _data_dir(self, sid: int) -> str:
        return os.path.join(self.runtime_dir, f"shard_{sid}")

    def _port(self, sid: int) -> int:
        return self.port_base + sid

    def start(self) -> None:
        try:
            for sid in range(self.n_total):
                self._start_one(sid)
            for sid in self.clients:
                self.clients[sid].set_epoch(self.route.epoch)
        except Exception:
            self.stop()
            raise

    def _start_one(self, sid: int) -> None:
        data_dir = self._data_dir(sid)
        os.makedirs(data_dir, exist_ok=True)
        log_path = os.path.join(self.runtime_dir, f"shard_{sid}.log")
        log = open(log_path, "a", encoding="utf-8")
        env = dict(os.environ)
        cmd = [
            sys.executable, "-m", "src.shard",
            "--id", str(sid), "--port", str(self._port(sid)),
            "--data-dir", data_dir, "--epoch", str(self.route.epoch),
        ]
        cwd = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        proc = subprocess.Popen(cmd, cwd=cwd, env=env, stdout=log, stderr=log)
        client = ShardClient(sid, "127.0.0.1", self._port(sid), timeout=10.0)
        deadline = time.time() + 15
        last: Exception | None = None
        while time.time() < deadline:
            if proc.poll() is not None:
                raise RuntimeError(f"shard {sid} exited during startup; see {log_path}")
            try:
                client.health()
                break
            except Exception as e:  # noqa: BLE001
                last = e
                time.sleep(0.1)
        else:
            raise RuntimeError(f"shard {sid} not ready: {last}")
        self.procs[sid] = proc
        self.clients[sid] = client
        self.pids[sid] = proc.pid
        self._save_pids()
        self.down.discard(sid)

    def _save_pids(self) -> None:
        tmp = self.pid_file + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump({str(k): v for k, v in self.pids.items()}, f)
        os.replace(tmp, self.pid_file)

    def stop(self) -> None:
        for sid, proc in list(self.procs.items()):
            if proc.poll() is None:
                proc.terminate()
        deadline = time.time() + 5
        for proc in list(self.procs.values()):
            while proc.poll() is None and time.time() < deadline:
                time.sleep(0.05)
            if proc.poll() is None:
                proc.kill()
        self.procs.clear()
        self.pids.clear()
        try:
            if os.path.exists(self.pid_file):
                os.remove(self.pid_file)
        except OSError:
            pass

    def kill_shard(self, sid: int) -> None:
        proc = self.procs.get(sid)
        if proc and proc.poll() is None:
            proc.kill()
            proc.wait(timeout=5)
        self.down.add(sid)
        self.pids.pop(sid, None)
        self._save_pids()

    def restart_shard(self, sid: int) -> None:
        self._start_one(sid)
        self.clients[sid].set_epoch(self.route.epoch)

    def set_epoch(self, epoch: int) -> None:
        self.route.epoch = epoch
        for sid, client in self.clients.items():
            if sid not in self.down:
                client.set_epoch(epoch)

    def active_ids(self) -> list[int]:
        # Include every shard in the current route: a down shard must make the
        # query fail fast, not silently shrink the result set.
        return list(range(self.route.n))

    def _call(self, sid: int, req: dict[str, Any]) -> dict[str, Any]:
        if sid in self.down:
            raise ShardUnavailable(sid, "shard is down")
        return self.clients[sid].call(req)

    # -- query helpers ---------------------------------------------------
    def scan(self, table: str, alias: str, predicates: list[dict[str, Any]]) -> list[dict[str, Any]]:
        rows: list[dict[str, Any]] = []
        for sid in self.active_ids():
            resp = self._call(sid, {
                "op": "scan", "table": table, "alias": alias,
                "predicates": predicates, "epoch": self.route.epoch,
            })
            rows.extend(resp.get("rows", []))
        return rows

    def aggregate(self, table: str, alias: str, group_by: list[dict[str, Any]],
                  aggs: list[dict[str, Any]], predicates: list[dict[str, Any]]) -> list[dict[str, Any]]:
        rows: list[dict[str, Any]] = []
        for sid in self.active_ids():
            resp = self._call(sid, {
                "op": "aggregate", "table": table, "alias": alias,
                "group_by": group_by, "aggs": aggs, "predicates": predicates,
                "epoch": self.route.epoch,
            })
            rows.extend(resp.get("rows", []))
        return rows

    def join_local(self, left_table: str, right_table: str, left_alias: str, right_alias: str,
                   left_col: str, right_col: str,
                   left_preds: list[dict[str, Any]], right_preds: list[dict[str, Any]]) -> list[dict[str, Any]]:
        rows: list[dict[str, Any]] = []
        for sid in self.active_ids():
            resp = self._call(sid, {
                "op": "join_local", "left_table": left_table, "right_table": right_table,
                "left_alias": left_alias, "right_alias": right_alias,
                "left_col": left_col, "right_col": right_col,
                "left_predicates": left_preds, "right_predicates": right_preds,
                "epoch": self.route.epoch,
            })
            rows.extend(resp.get("rows", []))
        return rows

    def join_broadcast(self, table: str, alias: str, broadcast_rows: list[dict[str, Any]],
                       broadcast_alias: str, local_col: str, broadcast_col: str,
                       predicates: list[dict[str, Any]]) -> list[dict[str, Any]]:
        rows: list[dict[str, Any]] = []
        for sid in self.active_ids():
            resp = self._call(sid, {
                "op": "join_broadcast", "table": table, "alias": alias,
                "broadcast_rows": broadcast_rows, "broadcast_alias": broadcast_alias,
                "local_col": local_col, "broadcast_col": broadcast_col,
                "predicates": predicates, "epoch": self.route.epoch,
            })
            rows.extend(resp.get("rows", []))
        return rows

    def join_bucket(self, sid: int, left_rows: list[dict[str, Any]], right_rows: list[dict[str, Any]],
                    left_col: str, right_col: str) -> list[dict[str, Any]]:
        resp = self._call(sid, {
            "op": "join_bucket", "left_rows": left_rows, "right_rows": right_rows,
            "left_col": left_col, "right_col": right_col, "epoch": self.route.epoch,
        })
        return resp.get("rows", [])

    def put(self, table: str, row: dict[str, Any], sid: int | None = None) -> None:
        if sid is None:
            sid = self.route.shard_for(table, row[SHARD_KEYS[table]])
        self._call(sid, {"op": "put", "table": table, "row": row, "epoch": self.route.epoch})

    def put_many(self, table: str, rows: list[dict[str, Any]], sid: int) -> None:
        if rows:
            self._call(sid, {"op": "put_many", "table": table, "rows": rows,
                             "epoch": self.route.epoch})

    def delete(self, table: str, pk: str, sid: int) -> None:
        self._call(sid, {"op": "delete", "table": table, "pk": pk, "epoch": self.route.epoch})

    def delete_many(self, table: str, keys: list[str], sid: int) -> None:
        if keys:
            self._call(sid, {"op": "delete_many", "table": table, "keys": keys,
                             "epoch": self.route.epoch})

    def all_rows(self, table: str, sid: int) -> list[dict[str, Any]]:
        resp = self._call(sid, {"op": "all_rows", "table": table, "epoch": self.route.epoch})
        return resp.get("rows", [])

    def checksum(self, table: str, sid: int) -> tuple[str, int]:
        resp = self._call(sid, {"op": "checksum", "table": table, "epoch": self.route.epoch})
        return resp["checksum"], resp["count"]

    def table_counts(self) -> dict[int, dict[str, int]]:
        out: dict[int, dict[str, int]] = {}
        for sid in self.active_ids():
            resp = self._call(sid, {"op": "table_counts", "epoch": self.route.epoch})
            out[sid] = resp.get("counts", {})
        return out

    def health(self) -> dict[int, dict[str, Any]]:
        out: dict[int, dict[str, Any]] = {}
        for sid, client in self.clients.items():
            try:
                out[sid] = client.health()
            except ShardError as e:
                out[sid] = {"ok": False, "error": str(e)}
        return out

    def partition(self, sid: int, dropped: bool = True) -> None:
        if sid in self.clients:
            self.clients[sid].dropped = dropped

    def info(self) -> dict[str, Any]:
        return {
            "n_active": self.route.n,
            "n_total": self.n_total,
            "strategy": self.route.strategy,
            "epoch": self.route.epoch,
            "ports": {sid: self._port(sid) for sid in range(self.n_total)},
            "down": sorted(self.down),
        }
