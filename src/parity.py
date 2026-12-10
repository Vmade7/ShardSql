"""The 20-query SQLite parity suite."""

from __future__ import annotations

import json
import sqlite3
from typing import Any

QUERIES: list[str] = [
    # 4 single-table filters
    "SELECT order_id, amount FROM orders WHERE status = 'paid' ORDER BY order_id LIMIT 20",
    "SELECT order_id, amount FROM orders WHERE amount > 500 AND status = 'pending' ORDER BY amount DESC LIMIT 20",
    "SELECT order_id, status FROM orders WHERE status IN ('paid','cancelled') ORDER BY order_id LIMIT 20",
    "SELECT order_id, customer_id FROM orders WHERE amount <= 100 ORDER BY order_id LIMIT 20",
    # 4 aggregates / group by
    "SELECT COUNT(*) FROM orders",
    "SELECT COUNT(order_id), COUNT(status) FROM orders",
    "SELECT status, COUNT(*) AS n FROM orders GROUP BY status ORDER BY status",
    "SELECT status, SUM(amount) AS s, AVG(amount) AS a FROM orders GROUP BY status ORDER BY status",
    # 2 more aggregates / group by
    "SELECT MIN(amount) AS mn, MAX(amount) AS mx FROM orders",
    "SELECT city, COUNT(*) AS n FROM customers GROUP BY city ORDER BY city",
    # 3 local joins
    "SELECT c.city, SUM(o.amount) AS total FROM customers c JOIN orders o ON c.customer_id = o.customer_id WHERE o.status = 'paid' GROUP BY c.city ORDER BY c.city",
    "SELECT c.customer_id, c.city, o.order_id FROM customers c JOIN orders o ON c.customer_id = o.customer_id ORDER BY o.order_id LIMIT 20",
    "SELECT c.city, COUNT(*) AS n FROM customers c JOIN orders o ON c.customer_id = o.customer_id GROUP BY c.city ORDER BY c.city",
    # 3 broadcast joins
    "SELECT p.category, COUNT(*) AS n FROM order_items oi JOIN products p ON oi.product_id = p.product_id GROUP BY p.category ORDER BY p.category",
    "SELECT p.product_id, SUM(oi.qty) AS qty FROM order_items oi JOIN products p ON oi.product_id = p.product_id GROUP BY p.product_id ORDER BY qty DESC LIMIT 10",
    "SELECT p.category, AVG(oi.price) AS avg_price FROM order_items oi JOIN products p ON oi.product_id = p.product_id GROUP BY p.category ORDER BY p.category",
    # 3 repartition joins
    "SELECT o.status, COUNT(*) AS n FROM order_items oi JOIN orders o ON oi.order_id = o.order_id GROUP BY o.status ORDER BY o.status",
    "SELECT o.order_id, o.status, oi.qty FROM order_items oi JOIN orders o ON oi.order_id = o.order_id ORDER BY o.order_id LIMIT 20",
    "SELECT o.customer_id, COUNT(*) AS n FROM order_items oi JOIN orders o ON oi.order_id = o.order_id GROUP BY o.customer_id ORDER BY n DESC, o.customer_id LIMIT 10",
    # empty aggregate / null-like boundary
    "SELECT COUNT(*) AS n, SUM(amount) AS s FROM orders WHERE status = 'does_not_exist'",
]


def _norm(v: Any) -> Any:
    if isinstance(v, float):
        return round(v, 6)
    return v


def _row_key(row: tuple) -> str:
    return json.dumps([_norm(v) for v in row], ensure_ascii=False, sort_keys=True, default=str)


def run_parity(engine, conn: sqlite3.Connection, queries: list[str] | None = None) -> list[dict[str, Any]]:
    queries = queries or QUERIES
    results: list[dict[str, Any]] = []
    for sql in queries:
        item: dict[str, Any] = {"sql": sql, "ok": False, "error": ""}
        try:
            ours = engine.execute(sql).rows
            ours_rows = [tuple(r.values()) for r in ours]
            expect = conn.execute(sql).fetchall()
            expect_rows = [tuple(r) for r in expect]
            ours_sorted = sorted(_row_key(r) for r in ours_rows)
            expect_sorted = sorted(_row_key(r) for r in expect_rows)
            item["ours_n"] = len(ours_rows)
            item["expect_n"] = len(expect_rows)
            item["ok"] = ours_sorted == expect_sorted
            if not item["ok"]:
                item["error"] = "row multiset mismatch"
                item["ours_sample"] = ours_rows[:3]
                item["expect_sample"] = expect_rows[:3]
        except Exception as e:  # noqa: BLE001
            item["error"] = repr(e)
        results.append(item)
    return results


# Deliberately ordered probes: the 20-query suite compares row multisets, so
# ORDER BY order itself is not checked there.  These probes use a unique key
# (order_id) and a deterministic tie-break so sequence equality is meaningful.
ORDER_PROBES: list[str] = [
    "SELECT order_id FROM orders ORDER BY order_id DESC LIMIT 20",
    "SELECT order_id, amount FROM orders ORDER BY order_id ASC LIMIT 20",
    "SELECT order_id, amount FROM orders ORDER BY amount DESC, order_id ASC LIMIT 20",
]


def run_order_probes(engine, conn: sqlite3.Connection,
                     queries: list[str] | None = None) -> list[dict[str, Any]]:
    queries = queries or ORDER_PROBES
    results: list[dict[str, Any]] = []
    for sql in queries:
        item: dict[str, Any] = {"sql": sql, "ok": False, "error": ""}
        try:
            ours = [tuple(r.values()) for r in engine.execute(sql).rows]
            expect = [tuple(r) for r in conn.execute(sql).fetchall()]
            ours_norm = [[_norm(v) for v in row] for row in ours]
            expect_norm = [[_norm(v) for v in row] for row in expect]
            item["ours_n"] = len(ours)
            item["expect_n"] = len(expect)
            item["ok"] = ours_norm == expect_norm
            if not item["ok"]:
                item["error"] = "ordered sequence mismatch"
                item["ours_sample"] = ours[:3]
                item["expect_sample"] = expect[:3]
        except Exception as e:  # noqa: BLE001
            item["error"] = repr(e)
        results.append(item)
    return results
