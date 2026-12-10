"""Per-shard table storage and local execution helpers."""

from __future__ import annotations

import hashlib
import json
import os
from typing import Any, Iterable

from .config import PRIMARY_KEYS, SCHEMA
from .expr import (
    Agg, Column, ExprError, agg_from_dict, eval_predicate, pred_from_dict,
    pred_to_dict,
)


def _pk(table: str, row: dict[str, Any]) -> str:
    return str(row[PRIMARY_KEYS[table]])


class TableStore:
    def __init__(self, table: str, data_dir: str):
        if table not in SCHEMA:
            raise ValueError(f"unknown table: {table}")
        self.table = table
        self.columns = list(SCHEMA[table])
        self.pk = PRIMARY_KEYS[table]
        self.path = os.path.join(data_dir, f"{table}.jsonl")
        self.rows: dict[str, dict[str, Any]] = {}
        os.makedirs(data_dir, exist_ok=True)
        self._load()

    def _load(self) -> None:
        if not os.path.exists(self.path):
            return
        with open(self.path, "r", encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                obj = json.loads(line)
                if isinstance(obj, dict) and obj.get("__delete__"):
                    self.rows.pop(str(obj["pk"]), None)
                else:
                    self.rows[_pk(self.table, obj)] = obj

    def _append(self, obj: dict[str, Any]) -> None:
        with open(self.path, "a", encoding="utf-8") as f:
            f.write(json.dumps(obj, ensure_ascii=False, separators=(",", ":")) + "\n")
            f.flush()

    def put(self, row: dict[str, Any]) -> None:
        key = _pk(self.table, row)
        clean = {c: row.get(c) for c in self.columns}
        self.rows[key] = clean
        self._append(clean)

    def put_many(self, rows: list[dict[str, Any]]) -> None:
        if not rows:
            return
        os.makedirs(os.path.dirname(self.path), exist_ok=True)
        with open(self.path, "a", encoding="utf-8") as f:
            for row in rows:
                clean = {c: row.get(c) for c in self.columns}
                self.rows[_pk(self.table, clean)] = clean
                f.write(json.dumps(clean, ensure_ascii=False, separators=(",", ":")) + "\n")
            f.flush()

    def delete_many(self, keys: list[str]) -> None:
        if not keys:
            return
        with open(self.path, "a", encoding="utf-8") as f:
            for key in keys:
                self.rows.pop(str(key), None)
                f.write(json.dumps({"__delete__": True, "pk": str(key)},
                                   separators=(",", ":")) + "\n")
            f.flush()

    def delete(self, key: str) -> None:
        self.delete_many([str(key)])

    def all_rows(self) -> list[dict[str, Any]]:
        return list(self.rows.values())

    def count(self) -> int:
        return len(self.rows)

    def checksum(self) -> str:
        h = hashlib.sha256()
        for key in sorted(self.rows):
            row = self.rows[key]
            h.update(key.encode("utf-8"))
            h.update(b"|")
            h.update(json.dumps(row, sort_keys=True, ensure_ascii=False).encode("utf-8"))
            h.update(b"\n")
        return h.hexdigest()

    # -- local execution -------------------------------------------------
    def scan(self, alias: str, preds: list[Any], columns: list[str] | None = None) -> list[dict[str, Any]]:
        cols = columns or self.columns
        out: list[dict[str, Any]] = []
        for row in self.rows.values():
            pref = {f"{alias}.{c}": row.get(c) for c in cols}
            if all(eval_predicate(p, pref) for p in preds):
                out.append(pref)
        return out

    def aggregate(self, alias: str, group_by: list[Column], aggs: list[Agg],
                  preds: list[Any]) -> list[dict[str, Any]]:
        groups: dict[tuple, dict[str, Any]] = {}
        for row in self.rows.values():
            pref = {f"{alias}.{c}": row.get(c) for c in self.columns}
            if not all(eval_predicate(p, pref) for p in preds):
                continue
            key = tuple(pref.get(c.key(pref)) for c in group_by)
            if key not in groups:
                groups[key] = {"__group__": key, "rows": []}
            groups[key]["rows"].append(pref)
        if not group_by and not groups:
            groups[()] = {"__group__": (), "rows": []}
        out: list[dict[str, Any]] = []
        for key, bucket in groups.items():
            item: dict[str, Any] = {}
            for i, c in enumerate(group_by):
                item[f"{c.table or alias}.{c.name}"] = key[i]
            rows = bucket["rows"]
            for i, agg in enumerate(aggs):
                item[f"__agg_{i}"] = _partial_agg(agg, rows, alias)
            out.append(item)
        return out


def _partial_agg(agg: Agg, rows: list[dict[str, Any]], alias: str) -> dict[str, Any]:
    if agg.func == "COUNT" and agg.arg is None:
        return {"count": len(rows)}
    if agg.arg is None:
        raise ExprError("aggregate requires an argument")
    vals = []
    for row in rows:
        try:
            v = row.get(agg.arg.key(row))
        except ExprError:
            v = None
        if v is not None:
            vals.append(v)
    if agg.func == "COUNT":
        return {"count": len(vals)}
    if agg.func == "SUM":
        return {"sum": sum(vals) if vals else None, "count": len(vals)}
    if agg.func == "AVG":
        return {"sum": sum(vals) if vals else None, "count": len(vals)}
    if agg.func == "MIN":
        return {"min": min(vals) if vals else None}
    if agg.func == "MAX":
        return {"max": max(vals) if vals else None}
    raise ExprError(f"unsupported aggregate: {agg.func}")
