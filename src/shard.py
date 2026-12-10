"""Shard process: local storage + local execution + JSON-lines RPC server."""

from __future__ import annotations

import argparse
import json
import os
import socketserver
import threading
from typing import Any

from .config import PRIMARY_KEYS, SCHEMA
from .expr import (
    Agg, Column, ExprError, agg_from_dict, eval_predicate, pred_from_dict,
)
from .storage import TableStore


class ShardApp:
    def __init__(self, shard_id: int, data_dir: str):
        self.shard_id = shard_id
        self.data_dir = data_dir
        self.epoch = 0
        self.lock = threading.RLock()
        self.stores = {t: TableStore(t, data_dir) for t in SCHEMA}

    # -- utils -----------------------------------------------------------
    def _store(self, table: str) -> TableStore:
        if table not in self.stores:
            raise ExprError(f"unknown table: {table}")
        return self.stores[table]

    def _check_epoch(self, req: dict[str, Any]) -> None:
        if "epoch" in req and int(req["epoch"]) != self.epoch:
            raise StaleEpoch(f"epoch {req['epoch']} != {self.epoch}")

    # -- handlers --------------------------------------------------------
    def health(self, req: dict[str, Any]) -> dict[str, Any]:
        return {
            "ok": True, "shard": self.shard_id, "epoch": self.epoch,
            "tables": {t: s.count() for t, s in self.stores.items()},
        }

    def set_epoch(self, req: dict[str, Any]) -> dict[str, Any]:
        with self.lock:
            self.epoch = int(req["epoch"])
        return {"ok": True, "shard": self.shard_id, "epoch": self.epoch}

    def scan(self, req: dict[str, Any]) -> dict[str, Any]:
        self._check_epoch(req)
        table = req["table"]
        alias = req["alias"]
        preds = [pred_from_dict(p) for p in req.get("predicates", [])]
        columns = req.get("columns")
        with self.lock:
            rows = self._store(table).scan(alias, preds, columns)
        return {"ok": True, "rows": rows, "rows_sent": len(rows), "shard": self.shard_id}

    def aggregate(self, req: dict[str, Any]) -> dict[str, Any]:
        self._check_epoch(req)
        table = req["table"]
        alias = req["alias"]
        preds = [pred_from_dict(p) for p in req.get("predicates", [])]
        group_by = [Column(c["name"], c.get("table")) for c in req.get("group_by", [])]
        aggs = [agg_from_dict(a) for a in req.get("aggs", [])]
        with self.lock:
            rows = self._store(table).aggregate(alias, group_by, aggs, preds)
        return {"ok": True, "rows": rows, "rows_sent": 0, "shard": self.shard_id}

    def join_local(self, req: dict[str, Any]) -> dict[str, Any]:
        self._check_epoch(req)
        left_table = req["left_table"]
        right_table = req["right_table"]
        la, ra = req["left_alias"], req["right_alias"]
        lc, rc = req["left_col"], req["right_col"]
        left_preds = [pred_from_dict(p) for p in req.get("left_predicates", [])]
        right_preds = [pred_from_dict(p) for p in req.get("right_predicates", [])]
        with self.lock:
            left_store = self._store(left_table)
            right_store = self._store(right_table)
            left_rows = left_store.scan(la, left_preds)
            right_rows = right_store.scan(ra, right_preds)
        rows = hash_join(left_rows, right_rows, f"{la}.{lc}", f"{ra}.{rc}")
        return {"ok": True, "rows": rows, "rows_sent": len(rows), "shard": self.shard_id}

    def join_broadcast(self, req: dict[str, Any]) -> dict[str, Any]:
        self._check_epoch(req)
        table = req["table"]
        alias = req["alias"]
        broadcast = req["broadcast_rows"]
        b_alias = req["broadcast_alias"]
        local_col = req["local_col"]
        b_col = req["broadcast_col"]
        preds = [pred_from_dict(p) for p in req.get("predicates", [])]
        with self.lock:
            local_rows = self._store(table).scan(alias, preds)
        rows = hash_join(local_rows, broadcast, f"{alias}.{local_col}", f"{b_alias}.{b_col}")
        return {"ok": True, "rows": rows, "rows_sent": len(rows), "shard": self.shard_id}

    def join_bucket(self, req: dict[str, Any]) -> dict[str, Any]:
        self._check_epoch(req)
        left_rows = req["left_rows"]
        right_rows = req["right_rows"]
        lc = req["left_col"]
        rc = req["right_col"]
        rows = hash_join(left_rows, right_rows, lc, rc)
        return {"ok": True, "rows": rows, "rows_sent": len(rows), "shard": self.shard_id}

    def put(self, req: dict[str, Any]) -> dict[str, Any]:
        self._check_epoch(req)
        table = req["table"]
        row = req["row"]
        with self.lock:
            self._store(table).put(row)
        return {"ok": True, "shard": self.shard_id}

    def put_many(self, req: dict[str, Any]) -> dict[str, Any]:
        self._check_epoch(req)
        table = req["table"]
        with self.lock:
            self._store(table).put_many(req.get("rows", []))
        return {"ok": True, "shard": self.shard_id, "count": len(req.get("rows", []))}

    def delete(self, req: dict[str, Any]) -> dict[str, Any]:
        self._check_epoch(req)
        table = req["table"]
        with self.lock:
            self._store(table).delete(req["pk"])
        return {"ok": True, "shard": self.shard_id}

    def delete_many(self, req: dict[str, Any]) -> dict[str, Any]:
        self._check_epoch(req)
        table = req["table"]
        with self.lock:
            self._store(table).delete_many(req.get("keys", []))
        return {"ok": True, "shard": self.shard_id, "count": len(req.get("keys", []))}

    def checksum(self, req: dict[str, Any]) -> dict[str, Any]:
        table = req["table"]
        with self.lock:
            store = self._store(table)
            return {"ok": True, "checksum": store.checksum(), "count": store.count(),
                    "shard": self.shard_id}

    def all_rows(self, req: dict[str, Any]) -> dict[str, Any]:
        table = req["table"]
        with self.lock:
            rows = self._store(table).all_rows()
        return {"ok": True, "rows": rows, "count": len(rows), "shard": self.shard_id}

    def table_counts(self, req: dict[str, Any]) -> dict[str, Any]:
        with self.lock:
            return {"ok": True, "counts": {t: s.count() for t, s in self.stores.items()},
                    "shard": self.shard_id}

    def handle(self, req: dict[str, Any]) -> dict[str, Any]:
        op = req.get("op")
        try:
            fn = getattr(self, op, None)
            if fn is None:
                return {"ok": False, "error": "UNSUPPORTED", "message": f"unknown op {op}"}
            return fn(req)
        except StaleEpoch as e:
            return {"ok": False, "error": "STALE_ROUTE", "message": str(e)}
        except ExprError as e:
            return {"ok": False, "error": "BAD_REQUEST", "message": str(e)}
        except Exception as e:  # keep the shard alive for the demo
            return {"ok": False, "error": "INTERNAL", "message": repr(e)}


class StaleEpoch(Exception):
    pass


def hash_join(left_rows: list[dict[str, Any]], right_rows: list[dict[str, Any]],
              left_key: str, right_key: str) -> list[dict[str, Any]]:
    """Inner equi-join; build on the right side. NULL keys never match."""
    index: dict[Any, list[dict[str, Any]]] = {}
    for r in right_rows:
        k = r.get(right_key)
        if k is None:
            continue
        index.setdefault(k, []).append(r)
    out: list[dict[str, Any]] = []
    for l in left_rows:
        k = l.get(left_key)
        if k is None:
            continue
        for r in index.get(k, ()):
            merged = dict(l)
            merged.update(r)
            out.append(merged)
    return out


class _Handler(socketserver.StreamRequestHandler):
    def handle(self) -> None:
        line = self.rfile.readline()
        if not line:
            return
        try:
            req = json.loads(line.decode("utf-8"))
            resp = self.server.app.handle(req)  # type: ignore[attr-defined]
        except Exception as e:
            resp = {"ok": False, "error": "BAD_JSON", "message": repr(e)}
        self.wfile.write((json.dumps(resp, ensure_ascii=False) + "\n").encode("utf-8"))


class _Server(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--id", type=int, required=True)
    ap.add_argument("--port", type=int, required=True)
    ap.add_argument("--data-dir", required=True)
    ap.add_argument("--epoch", type=int, default=0)
    args = ap.parse_args()

    os.makedirs(args.data_dir, exist_ok=True)
    app = ShardApp(args.id, args.data_dir)
    app.epoch = args.epoch
    server = _Server(("127.0.0.1", args.port), _Handler)
    server.app = app  # type: ignore[attr-defined]
    print(f"SHARD_READY id={args.id} port={args.port}", flush=True)
    try:
        server.serve_forever(poll_interval=0.2)
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
