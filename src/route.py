"""Sharding functions and versioned route table."""

from __future__ import annotations

import bisect
import hashlib
import json
import os
from dataclasses import dataclass, field
from typing import Any, Iterable

from .config import SCHEMA, SHARD_KEYS


def hash64(value: Any) -> int:
    return int(hashlib.sha1(str(value).encode("utf-8")).hexdigest()[:16], 16)


@dataclass
class Route:
    strategy: str
    n: int
    epoch: int = 0
    ranges: dict[str, list[tuple[Any, Any, int]]] = field(default_factory=dict)
    ring: list[tuple[int, int]] = field(default_factory=list)

    def shard_for(self, table: str, key: Any) -> int:
        if self.strategy == "hash":
            return hash64(key) % self.n
        if self.strategy == "range":
            rs = self.ranges.get(table, [])
            if not rs:
                return 0
            starts = [r[0] for r in rs]
            idx = bisect.bisect_right(starts, str(key)) - 1
            if idx < 0:
                idx = 0
            return rs[min(idx, len(rs) - 1)][2]
        if self.strategy == "consistent":
            if not self.ring:
                return 0
            h = hash64(key)
            i = bisect.bisect_left(self.ring, (h, -1)) % len(self.ring)
            return self.ring[i][1]
        raise ValueError(f"unknown strategy: {self.strategy}")

    def table_for_shard(self, table: str, shard: int, rows: Iterable[dict[str, Any]]) -> list[dict[str, Any]]:
        key_col = SHARD_KEYS[table]
        return [r for r in rows if self.shard_for(table, r[key_col]) == shard]

    def to_dict(self) -> dict[str, Any]:
        return {
            "strategy": self.strategy,
            "n": self.n,
            "epoch": self.epoch,
            "ranges": {t: [[str(a), str(b), s] for a, b, s in rs] for t, rs in self.ranges.items()},
            "ring": [[p, s] for p, s in self.ring],
        }

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> "Route":
        return cls(
            strategy=d.get("strategy", "hash"),
            n=int(d.get("n", 3)),
            epoch=int(d.get("epoch", 0)),
            ranges={t: [(a, b, int(s)) for a, b, s in rs] for t, rs in d.get("ranges", {}).items()},
            ring=[(int(p), int(s)) for p, s in d.get("ring", [])],
        )

def write_metadata(route: "Route", path: str, migration: dict[str, Any] | None = None) -> None:
    """Write a diagnostic metadata snapshot atomically.

    The live route is rebuilt from config/data at startup; this file is for
    inspection/evidence, not for recovery.
    """
    payload = {
        "schema": SCHEMA,
        "shard_keys": SHARD_KEYS,
        "route": route.to_dict(),
        "epoch": route.epoch,
        "migration": migration or {},
    }
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(payload, f, ensure_ascii=False, indent=2)
    os.replace(tmp, path)


def build_route(strategy: str, n: int, keys_by_table: dict[str, list[Any]] | None = None,
                epoch: int = 0) -> Route:
    route = Route(strategy=strategy, n=n, epoch=epoch)
    if strategy == "range":
        for table, cols in SCHEMA.items():
            keys = sorted({str(r) for r in (keys_by_table or {}).get(table, [])})
            if not keys:
                route.ranges[table] = [("", "~", 0)]
                continue
            size = max(1, (len(keys) + n - 1) // n)
            rs: list[tuple[Any, Any, int]] = []
            for sid in range(n):
                chunk = keys[sid * size:(sid + 1) * size]
                if not chunk:
                    continue
                rs.append((chunk[0], chunk[-1], sid))
            if not rs:
                rs = [("", "~", 0)]
            route.ranges[table] = rs
    elif strategy == "consistent":
        ring: list[tuple[int, int]] = []
        for sid in range(n):
            for v in range(100):
                ring.append((hash64(f"{sid}#{v}"), sid))
        ring.sort()
        route.ring = ring
    elif strategy != "hash":
        raise ValueError(f"unknown strategy: {strategy}")
    return route
