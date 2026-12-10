"""Coordinator query engine: parse -> plan -> execute -> merge."""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from typing import Any, Iterable

from .cluster import Cluster
from .config import SCHEMA, SHARD_KEYS
from .cost import CostPlan, Stats, choose_join, is_co_partitioned
from .expr import (
    Agg, And, Column, Compare, In, JoinRef, Or, Query, SelectItem, Star,
    combine_and, eval_predicate, pred_columns, pred_to_dict,
)
from .parser import parse_sql
from .route import hash64


class QueryEngineError(RuntimeError):
    pass


@dataclass
class Result:
    rows: list[dict[str, Any]]
    plan: list[str] = field(default_factory=list)
    metrics: dict[str, Any] = field(default_factory=dict)
    sql: str = ""


def _hash_join(left_rows: list[dict[str, Any]], right_rows: list[dict[str, Any]],
               left_key: str, right_key: str) -> list[dict[str, Any]]:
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


class Engine:
    def __init__(self, cluster: Cluster, stats: Stats):
        self.cluster = cluster
        self.stats = stats

    # -- column resolution ----------------------------------------------
    def _aliases(self, q: Query) -> dict[str, str]:
        aliases = {q.from_table.ref: q.from_table.name}
        for j in q.joins:
            aliases[j.table.ref] = j.table.name
        return aliases

    def _resolve_col(self, col: Column, aliases: dict[str, str]) -> Column:
        if col.table:
            if col.table not in aliases:
                raise QueryEngineError(f"unknown table alias: {col.table}")
            return Column(col.name, col.table)
        matches = [a for a, t in aliases.items() if col.name in SCHEMA[t]]
        if len(matches) == 1:
            return Column(col.name, matches[0])
        if not matches:
            # Could be a select alias used in ORDER BY; leave it unresolved.
            return col
        raise QueryEngineError(f"ambiguous column: {col.name}")

    def _resolve_pred(self, pred: Any, aliases: dict[str, str]) -> Any:
        if pred is None:
            return None
        if isinstance(pred, Compare):
            return Compare(self._resolve_col(pred.col, aliases), pred.op, pred.value)
        if isinstance(pred, In):
            return In(self._resolve_col(pred.col, aliases), pred.values)
        if isinstance(pred, And):
            return And(self._resolve_pred(pred.left, aliases), self._resolve_pred(pred.right, aliases))
        if isinstance(pred, Or):
            return Or(self._resolve_pred(pred.left, aliases), self._resolve_pred(pred.right, aliases))
        raise QueryEngineError(f"unsupported predicate: {type(pred).__name__}")

    def _split_where(self, where: Any, aliases: dict[str, str]) -> tuple[dict[str, list[Any]], Any | None]:
        per: dict[str, list[Any]] = {a: [] for a in aliases}
        residual: list[Any] = []
        if where is None:
            return per, None
        conjuncts = []
        stack = [where]
        while stack:
            p = stack.pop()
            if isinstance(p, And):
                stack.append(p.left)
                stack.append(p.right)
            else:
                conjuncts.append(p)
        for p in conjuncts:
            tabs = {c.table for c in pred_columns(p) if c.table}
            if len(tabs) == 1:
                per[next(iter(tabs))].append(p)
            else:
                residual.append(p)
        return per, combine_and(residual)

    # -- public API -------------------------------------------------------
    def execute(self, sql: str) -> Result:
        t0 = time.perf_counter()
        q = parse_sql(sql)
        aliases = self._aliases(q)
        where = self._resolve_pred(q.where, aliases)
        per_preds, residual = self._split_where(where, aliases)

        if len(q.joins) > 1:
            raise QueryEngineError("this prototype supports at most one JOIN")
        join = q.joins[0] if q.joins else None

        plan: list[str] = []
        transfer_rows = 0
        scan_rows = 0
        strategy = "scan"

        if join is None:
            table = q.from_table.name
            alias = q.from_table.ref
            preds = per_preds.get(alias, [])
            has_agg = bool(q.group_by) or any(isinstance(s.expr, Agg) for s in q.select)
            if has_agg:
                rows = self._aggregate_single(table, alias, q, preds)
                scan_rows = self.stats.row_count.get(table, 0)
                strategy = "partial_aggregate"
                plan.append(f"PartialAggregate({table} AS {alias})")
            else:
                rows = self.cluster.scan(table, alias, [pred_to_dict(p) for p in preds])
                scan_rows = len(rows)
                strategy = "scan"
                plan.append(f"Scan({table} AS {alias}) preds={len(preds)}")
                if residual is not None:
                    rows = [r for r in rows if eval_predicate(residual, r)]
                    plan.append("ResidualFilter")
            out = self._project(rows, q, aliases)
            out = self._order_limit(out, q)
        else:
            left_table = q.from_table.name
            left_alias = q.from_table.ref
            right_table = join.table.name
            right_alias = join.table.ref
            left_col = self._resolve_col(join.left, aliases)
            right_col = self._resolve_col(join.right, aliases)
            if left_col.table != left_alias and right_col.table == left_alias:
                # Make sure left is the FROM side.
                left_col, right_col = right_col, left_col
            lpreds = per_preds.get(left_alias, [])
            rpreds = per_preds.get(right_alias, [])
            cost = choose_join(left_table, right_table, left_col.name, right_col.name,
                               lpreds, rpreds, self.stats, self.cluster.route.n,
                               self.cluster.route.strategy)
            strategy = cost.strategy
            plan.append(f"Join({left_alias}.{left_col.name} = {right_alias}.{right_col.name}) "
                        f"strategy={cost.strategy} est_transfer={cost.est_transfer:.0f}")
            plan.extend("  " + line for line in cost.lines())

            if cost.strategy == "local":
                joined = self.cluster.join_local(
                    left_table, right_table, left_alias, right_alias,
                    left_col.name, right_col.name,
                    [pred_to_dict(p) for p in lpreds],
                    [pred_to_dict(p) for p in rpreds],
                )
                transfer_rows = len(joined)
                scan_rows = 0
            elif cost.strategy == "broadcast":
                small_is_left = cost.note == "broadcast left side"
                if small_is_left:
                    small_rows = self.cluster.scan(left_table, left_alias,
                                                   [pred_to_dict(p) for p in lpreds])
                    scan_rows += len(small_rows)
                    joined = self.cluster.join_broadcast(
                        right_table, right_alias, small_rows, left_alias,
                        right_col.name, left_col.name,
                        [pred_to_dict(p) for p in rpreds],
                    )
                    transfer_rows = self.cluster.route.n * len(small_rows) + len(joined)
                else:
                    small_rows = self.cluster.scan(right_table, right_alias,
                                                   [pred_to_dict(p) for p in rpreds])
                    scan_rows += len(small_rows)
                    joined = self.cluster.join_broadcast(
                        left_table, left_alias, small_rows, right_alias,
                        left_col.name, right_col.name,
                        [pred_to_dict(p) for p in lpreds],
                    )
                    transfer_rows = self.cluster.route.n * len(small_rows) + len(joined)
            elif cost.strategy == "repartition":
                left_rows = self.cluster.scan(left_table, left_alias,
                                              [pred_to_dict(p) for p in lpreds])
                right_rows = self.cluster.scan(right_table, right_alias,
                                               [pred_to_dict(p) for p in rpreds])
                scan_rows += len(left_rows) + len(right_rows)
                left_key = f"{left_alias}.{left_col.name}"
                right_key = f"{right_alias}.{right_col.name}"
                n = self.cluster.route.n
                lb: dict[int, list[dict[str, Any]]] = {i: [] for i in range(n)}
                rb: dict[int, list[dict[str, Any]]] = {i: [] for i in range(n)}
                for r in left_rows:
                    k = r.get(left_key)
                    if k is not None:
                        lb[hash64(k) % n].append(r)
                for r in right_rows:
                    k = r.get(right_key)
                    if k is not None:
                        rb[hash64(k) % n].append(r)
                joined = []
                for sid in range(n):
                    if sid in self.cluster.down:
                        from .client import ShardUnavailable
                        raise ShardUnavailable(sid, "shard is down")
                    if lb[sid] or rb[sid]:
                        joined.extend(self.cluster.join_bucket(sid, lb[sid], rb[sid], left_key, right_key))
                transfer_rows = len(left_rows) + len(right_rows) + len(joined)
            else:  # coordinator fallback
                left_rows = self.cluster.scan(left_table, left_alias,
                                              [pred_to_dict(p) for p in lpreds])
                right_rows = self.cluster.scan(right_table, right_alias,
                                               [pred_to_dict(p) for p in rpreds])
                scan_rows += len(left_rows) + len(right_rows)
                joined = _hash_join(left_rows, right_rows,
                                    f"{left_alias}.{left_col.name}", f"{right_alias}.{right_col.name}")
                transfer_rows = len(left_rows) + len(right_rows) + len(joined)

            if residual is not None:
                joined = [r for r in joined if eval_predicate(residual, r)]
                plan.append("ResidualFilter")
            if q.group_by or any(isinstance(s.expr, Agg) for s in q.select):
                rows = self._aggregate_rows(joined, q, aliases)
                plan.append("FinalAggregate")
            else:
                rows = joined
            out = self._project(rows, q, aliases)
            out = self._order_limit(out, q)

        elapsed = (time.perf_counter() - t0) * 1000
        metrics = {
            "strategy": strategy,
            "scan_rows": scan_rows,
            "transfer_rows": transfer_rows,
            "result_rows": len(out),
            "elapsed_ms": round(elapsed, 3),
        }
        plan.append(f"Result rows={len(out)} transfer_rows={transfer_rows} elapsed={elapsed:.1f}ms")
        return Result(out, plan, metrics, sql)

    # -- aggregation ------------------------------------------------------
    def _aggregate_single(self, table: str, alias: str, q: Query,
                          preds: list[Any]) -> list[dict[str, Any]]:
        group_by = [self._resolve_col(c, {alias: table}) for c in q.group_by]
        aggs = [s.expr for s in q.select if isinstance(s.expr, Agg)]
        group_dicts = [{"table": c.table, "name": c.name} for c in group_by]
        agg_dicts = [{
            "func": a.func,
            "arg": {"table": a.arg.table, "name": a.arg.name} if a.arg else None,
            "alias": a.alias,
        } for a in aggs]
        partials = self.cluster.aggregate(table, alias, group_dicts, agg_dicts,
                                          [pred_to_dict(p) for p in preds])
        return self._merge_partials(partials, group_by, aggs)

    def _merge_partials(self, partials: list[dict[str, Any]], group_by: list[Column],
                        aggs: list[Agg]) -> list[dict[str, Any]]:
        groups: dict[tuple, dict[str, Any]] = {}
        for p in partials:
            key = tuple(p.get(f"{c.table}.{c.name}") for c in group_by)
            acc = groups.setdefault(key, {"__group__": key, "aggs": [None] * len(aggs)})
            for i, agg in enumerate(aggs):
                part = p.get(f"__agg_{i}")
                acc["aggs"][i] = _merge_agg_partial(acc["aggs"][i], part, agg.func)
        if not group_by and not groups:
            groups[()] = {"__group__": (), "aggs": [_empty_agg(a.func) for a in aggs]}
        out: list[dict[str, Any]] = []
        for key, acc in groups.items():
            row: dict[str, Any] = {}
            for i, c in enumerate(group_by):
                row[f"{c.table}.{c.name}"] = key[i]
            for i, agg in enumerate(aggs):
                row[f"__agg_{i}"] = _finalize_agg(acc["aggs"][i], agg.func)
            out.append(row)
        return out

    def _aggregate_rows(self, rows: list[dict[str, Any]], q: Query,
                        aliases: dict[str, str]) -> list[dict[str, Any]]:
        group_by = [self._resolve_col(c, aliases) for c in q.group_by]
        aggs = [s.expr for s in q.select if isinstance(s.expr, Agg)]
        groups: dict[tuple, list[dict[str, Any]]] = {}
        for r in rows:
            key = tuple(r.get(f"{c.table}.{c.name}") if c.table else r.get(c.name)
                        for c in group_by)
            groups.setdefault(key, []).append(r)
        if not group_by and not groups:
            groups[()] = []
        out: list[dict[str, Any]] = []
        for key, bucket in groups.items():
            item: dict[str, Any] = {}
            for i, c in enumerate(group_by):
                item[f"{c.table}.{c.name}"] = key[i]
            for i, agg in enumerate(aggs):
                item[f"__agg_{i}"] = _eval_agg(agg, bucket)
            out.append(item)
        return out

    # -- projection / order ----------------------------------------------
    def _project(self, rows: list[dict[str, Any]], q: Query,
                 aliases: dict[str, str]) -> list[dict[str, Any]]:
        out: list[dict[str, Any]] = []
        agg_index = {}
        ai = 0
        for s in q.select:
            if isinstance(s.expr, Agg):
                agg_index[id(s.expr)] = ai
                ai += 1
        for r in rows:
            item: dict[str, Any] = {}
            for s in q.select:
                expr = s.expr
                if isinstance(expr, Star):
                    for k, v in r.items():
                        if not k.startswith("__"):
                            item[k] = v
                elif isinstance(expr, Column):
                    col = self._resolve_col(expr, aliases)
                    key = f"{col.table}.{col.name}" if col.table else col.name
                    if key not in r and col.name in r:
                        key = col.name
                    name = s.alias or col.name
                    item[name] = r.get(key)
                elif isinstance(expr, Agg):
                    idx = agg_index[id(expr)]
                    name = s.alias or _agg_name(expr)
                    item[name] = r.get(f"__agg_{idx}")
            out.append(item)
        return out

    def _order_limit(self, rows: list[dict[str, Any]], q: Query) -> list[dict[str, Any]]:
        for col, desc in reversed(q.order_by):
            rows = sorted(rows, key=lambda r, c=col: _sort_key(r, c), reverse=desc)
        if q.limit is not None:
            rows = rows[:q.limit]
        return rows


def _sort_key(row: dict[str, Any], col: Column) -> tuple[bool, Any]:
    keys = []
    if col.table:
        keys.append(f"{col.table}.{col.name}")
    keys.append(col.name)
    for k in keys:
        if k in row:
            v = row[k]
            return (v is None, v)
    suffix = [k for k in row if k.endswith("." + col.name)]
    if len(suffix) == 1:
        v = row[suffix[0]]
        return (v is None, v)
    return (True, None)


def _agg_name(agg: Agg) -> str:
    if agg.func == "COUNT" and agg.arg is None:
        return "COUNT(*)"
    arg = f"{agg.arg.table}.{agg.arg.name}" if agg.arg and agg.arg.table else (agg.arg.name if agg.arg else "")
    return f"{agg.func}({arg})"


def _empty_agg(func: str) -> dict[str, Any]:
    if func == "COUNT":
        return {"count": 0}
    if func in ("SUM", "AVG"):
        return {"sum": None, "count": 0}
    return {"min": None, "max": None}


def _merge_agg_partial(acc: dict[str, Any] | None, part: dict[str, Any] | None,
                       func: str) -> dict[str, Any]:
    if acc is None:
        acc = _empty_agg(func)
    if part is None:
        return acc
    if func == "COUNT":
        acc["count"] = acc.get("count", 0) + part.get("count", 0)
    elif func in ("SUM", "AVG"):
        p_sum = part.get("sum")
        p_count = part.get("count", 0)
        if p_count:
            acc["count"] = acc.get("count", 0) + p_count
            if acc.get("sum") is None:
                acc["sum"] = p_sum
            elif p_sum is not None:
                acc["sum"] += p_sum
    elif func == "MIN":
        v = part.get("min")
        if v is not None and (acc.get("min") is None or v < acc["min"]):
            acc["min"] = v
    elif func == "MAX":
        v = part.get("max")
        if v is not None and (acc.get("max") is None or v > acc["max"]):
            acc["max"] = v
    return acc


def _finalize_agg(acc: dict[str, Any], func: str) -> Any:
    if func == "COUNT":
        return acc.get("count", 0)
    if func == "SUM":
        return acc.get("sum") if acc.get("count", 0) else None
    if func == "AVG":
        c = acc.get("count", 0)
        return (acc.get("sum") / c) if c else None
    if func == "MIN":
        return acc.get("min")
    if func == "MAX":
        return acc.get("max")
    return None


def _eval_agg(agg: Agg, rows: list[dict[str, Any]]) -> Any:
    if agg.func == "COUNT" and agg.arg is None:
        return len(rows)
    if agg.arg is None:
        return None
    key = f"{agg.arg.table}.{agg.arg.name}" if agg.arg.table else agg.arg.name
    vals = []
    for r in rows:
        v = r.get(key)
        if v is None:
            # Try suffix for unqualified columns.
            if not agg.arg.table:
                matches = [k for k in r if k.endswith("." + agg.arg.name)]
                if len(matches) == 1:
                    v = r[matches[0]]
        if v is not None:
            vals.append(v)
    if agg.func == "COUNT":
        return len(vals)
    if agg.func == "SUM":
        return sum(vals) if vals else None
    if agg.func == "AVG":
        return (sum(vals) / len(vals)) if vals else None
    if agg.func == "MIN":
        return min(vals) if vals else None
    if agg.func == "MAX":
        return max(vals) if vals else None
    return None
