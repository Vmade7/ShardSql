"""Row-count cost model for JOIN strategy selection."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from .config import SCHEMA, SHARD_KEYS
from .expr import In, Literal


def _sel_one(pred: Any) -> float:
    # A deliberately simple selectivity model. It is tuned for the demo data
    # (status='paid' is about half the rows, IN lists are small).
    if isinstance(pred, In):
        return min(0.8, max(0.1, len(pred.values) / 10.0))
    return 0.5


def selectivity(preds: list[Any]) -> float:
    s = 1.0
    for p in preds:
        s *= _sel_one(p)
    return s


@dataclass
class Stats:
    row_count: dict[str, int]
    ndv: dict[str, dict[str, int]]

    @classmethod
    def from_data(cls, data: dict[str, list[dict[str, Any]]]) -> "Stats":
        row_count = {t: len(rows) for t, rows in data.items()}
        ndv: dict[str, dict[str, int]] = {}
        for table, rows in data.items():
            ndv[table] = {}
            for col in SCHEMA[table]:
                ndv[table][col] = len({r.get(col) for r in rows})
        return cls(row_count, ndv)

    def estimate_rows(self, table: str, preds: list[Any]) -> float:
        return max(1.0, self.row_count.get(table, 1) * selectivity(preds))

    def ndv_of(self, table: str, col: str) -> int:
        return max(1, self.ndv.get(table, {}).get(col, 1))


@dataclass
class CostPlan:
    strategy: str
    est_left: float
    est_right: float
    est_result: float
    est_transfer: float
    note: str = ""

    def lines(self) -> list[str]:
        return [
            f"strategy={self.strategy}",
            f"est_left={self.est_left:.0f} est_right={self.est_right:.0f} "
            f"est_result={self.est_result:.0f} est_transfer={self.est_transfer:.0f}",
            self.note,
        ]


def is_co_partitioned(left_table: str, right_table: str, left_col: str, right_col: str,
                      strategy: str, n: int) -> bool:
    return (
        SHARD_KEYS.get(left_table) == left_col
        and SHARD_KEYS.get(right_table) == right_col
        and strategy in ("hash", "range", "consistent")
        and n >= 1
    )


def choose_join(left_table: str, right_table: str, left_col: str, right_col: str,
                left_preds: list[Any], right_preds: list[Any],
                stats: Stats, n: int, strategy: str) -> CostPlan:
    r_left = stats.estimate_rows(left_table, left_preds)
    r_right = stats.estimate_rows(right_table, right_preds)
    ndv = max(stats.ndv_of(left_table, left_col), stats.ndv_of(right_table, right_col))
    r_result = max(1.0, r_left * r_right / ndv)

    local_ok = is_co_partitioned(left_table, right_table, left_col, right_col, strategy, n)
    candidates: list[CostPlan] = []
    if local_ok:
        candidates.append(CostPlan("local", r_left, r_right, r_result, r_result,
                                   "co-partitioned on the join key"))
    # Broadcast only makes sense for a genuinely small side. Without this
    # guard the row-count model would broadcast a 100k-row table just because
    # it is slightly smaller than the other side.
    small, large = (r_left, r_right) if r_left <= r_right else (r_right, r_left)
    broadcast_ok = small <= 20000 and small <= 0.25 * max(1.0, large)
    if broadcast_ok:
        if r_left <= r_right:
            candidates.append(CostPlan("broadcast", r_left, r_right, r_result,
                                       n * r_left + r_result, "broadcast left side"))
        else:
            candidates.append(CostPlan("broadcast", r_left, r_right, r_result,
                                       n * r_right + r_result, "broadcast right side"))
    candidates.append(CostPlan("repartition", r_left, r_right, r_result,
                               r_left + r_right + r_result, "shuffle both sides"))
    # Retained as a manual debugging fallback.  It has the same transfer
    # estimate as repartition and sorts last on ties, so the current model
    # never selects it; it is not counted as a fourth JOIN strategy.
    candidates.append(CostPlan("coordinator", r_left, r_right, r_result,
                               r_left + r_right + r_result, "fallback: join at coordinator"))
    # Stable preference on ties: local > broadcast > repartition > coordinator.
    order = {"local": 0, "broadcast": 1, "repartition": 2, "coordinator": 3}
    candidates.sort(key=lambda c: (c.est_transfer, order[c.strategy]))
    return candidates[0]


def critical_small_rows(large_rows: int, n: int) -> float:
    return large_rows / max(1, n - 1)
