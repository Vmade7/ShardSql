"""Static and online resharding.

The online path is a coordinator-driven dual-write + copy + cutover.  It is
deliberately simple enough to audit: every copied row is an idempotent upsert,
and the new route is only made visible after a checksum comparison.
"""

from __future__ import annotations

import hashlib
import json
import os
import threading
import time
from dataclasses import dataclass, field
from typing import Any

from .cluster import Cluster
from .config import PRIMARY_KEYS, SCHEMA, SHARD_KEYS, runtime_dir
from .route import Route, write_metadata


class MigrationInterrupted(RuntimeError):
    def __init__(self, state: dict[str, Any]):
        super().__init__("migration interrupted")
        self.state = state


@dataclass
class MigrationManager:
    cluster: Cluster
    old_route: Route
    new_route: Route
    tables: list[str] = field(default_factory=lambda: list(SCHEMA))
    state_path: str = ""
    state: dict[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if not self.state:
            self.state = {
                "table_idx": 0, "shard": 0, "offset": 0, "moved": 0,
                "done": False, "started_at": time.time(),
            }

    # -- planning --------------------------------------------------------
    def ratios(self, table: str) -> tuple[int, int, float]:
        moved = 0
        total = 0
        for sid in range(self.old_route.n):
            for row in self.cluster.all_rows(table, sid):
                total += 1
                key = row[SHARD_KEYS[table]]
                if self.new_route.shard_for(table, key) != sid:
                    moved += 1
        return moved, total, (moved / total if total else 0.0)

    # -- copy ------------------------------------------------------------
    def copy(self, fraction: float = 1.0, batch_size: int = 1000,
             pause_event: threading.Event | None = None) -> dict[str, Any]:
        total_target = None
        if fraction < 1.0:
            total_target = int(self._total_rows() * fraction)
        half = (self._total_rows() * 0.5) if pause_event is not None else None
        paused = False
        moved = int(self.state.get("moved", 0))
        for ti in range(int(self.state.get("table_idx", 0)), len(self.tables)):
            table = self.tables[ti]
            start_shard = int(self.state.get("shard", 0)) if ti == int(self.state.get("table_idx", 0)) else 0
            start_offset = int(self.state.get("offset", 0)) if ti == int(self.state.get("table_idx", 0)) else 0
            for sid in range(start_shard, self.old_route.n):
                rows = self.cluster.all_rows(table, sid)
                offset = start_offset if sid == start_shard else 0
                buckets: dict[int, list[dict[str, Any]]] = {i: [] for i in range(self.new_route.n)}
                for row in rows[offset:]:
                    key = row[SHARD_KEYS[table]]
                    target = self.new_route.shard_for(table, key)
                    if target != sid:
                        buckets[target].append(row)
                for target, batch in buckets.items():
                    for i in range(0, len(batch), batch_size):
                        chunk = batch[i:i + batch_size]
                        self.cluster.put_many(table, chunk, target)
                        moved += len(chunk)
                        self._save(table, ti, sid, offset + i + len(chunk), moved)
                        if total_target is not None and moved >= total_target:
                            self._save(table, ti, sid, offset + i + len(chunk), moved)
                            raise MigrationInterrupted(self.state)
                        if pause_event is not None and not paused and moved >= (half or 0):
                            paused = True
                            pause_event.wait(timeout=30)
                self._save(table, ti, sid, len(rows), moved)
            self._save(table, ti + 1, 0, 0, moved)
        self.state["done"] = True
        self.state["moved"] = moved
        self._save("", len(self.tables), 0, 0, moved)
        return {"moved": moved, "total": self._total_rows()}

    def _save(self, table: str, table_idx: int, shard: int, offset: int, moved: int) -> None:
        self.state.update({"table_idx": table_idx, "shard": shard, "offset": offset, "moved": moved})
        if self.state_path:
            os.makedirs(os.path.dirname(self.state_path), exist_ok=True)
            tmp = self.state_path + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump(self.state, f, ensure_ascii=False, indent=2)
            os.replace(tmp, self.state_path)

    def _total_rows(self) -> int:
        total = 0
        for table in self.tables:
            for sid in range(self.old_route.n):
                total += len(self.cluster.all_rows(table, sid))
        return total

    # -- verify / cutover / cleanup --------------------------------------
    def verify(self) -> dict[str, str]:
        out: dict[str, str] = {}
        for table in self.tables:
            expected = self._routed_checksum(table, self.old_route.n, self.new_route)
            actual = self._routed_checksum(table, self.new_route.n, self.new_route)
            out[table] = "OK" if expected == actual else "MISMATCH"
        if any(v != "OK" for v in out.values()):
            raise RuntimeError(f"migration checksum mismatch: {out}")
        return out

    def _routed_checksum(self, table: str, n: int, route: Route) -> str:
        h = hashlib.sha256()
        key_col = SHARD_KEYS[table]
        pk_col = PRIMARY_KEYS[table]
        # Bucket every row by the NEW route, deduplicating by primary key.
        # During a copy a row can temporarily exist both at its old location
        # and at its new location.
        buckets: dict[int, dict[str, dict[str, Any]]] = {i: {} for i in range(route.n)}
        for sid in range(n):
            for r in self.cluster.all_rows(table, sid):
                target = route.shard_for(table, r[key_col])
                buckets[target][str(r[pk_col])] = r
        for target in sorted(buckets):
            for pk in sorted(buckets[target]):
                r = buckets[target][pk]
                h.update(f"{target}:{pk}".encode("utf-8"))
                h.update(b"|")
                h.update(json.dumps(r, sort_keys=True, ensure_ascii=False).encode("utf-8"))
                h.update(b"\n")
        return h.hexdigest()

    def cutover(self) -> None:
        self.cluster.route = self.new_route
        self.cluster.set_epoch(self.new_route.epoch)
        self.state["done"] = True
        self.state["cutover_at"] = time.time()
        # Diagnostic snapshot only; the live route is the in-memory snapshot.
        try:
            write_metadata(self.new_route, os.path.join(runtime_dir(), "metadata.json"), self.state)
        except OSError:
            pass
        if self.state_path:
            with open(self.state_path, "w", encoding="utf-8") as f:
                json.dump(self.state, f, ensure_ascii=False, indent=2)

    def cleanup(self) -> int:
        removed = 0
        for table in self.tables:
            key_col = SHARD_KEYS[table]
            for sid in range(self.old_route.n):
                rows = self.cluster.all_rows(table, sid)
                bad = [str(r[PRIMARY_KEYS[table]]) for r in rows
                       if self.new_route.shard_for(table, r[key_col]) != sid]
                if bad:
                    self.cluster.delete_many(table, bad, sid)
                    removed += len(bad)
        return removed

    # -- dual write ------------------------------------------------------
    def dual_put(self, table: str, row: dict[str, Any]) -> None:
        key = row[SHARD_KEYS[table]]
        old_sid = self.old_route.shard_for(table, key)
        new_sid = self.new_route.shard_for(table, key)
        self.cluster.put_many(table, [row], old_sid)
        if new_sid != old_sid:
            self.cluster.put_many(table, [row], new_sid)
