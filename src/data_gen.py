"""Deterministic demo data generation, shard bulk-load and SQLite baseline."""

from __future__ import annotations

import json
import os
import random
import sqlite3
from typing import Any

from .config import SCHEMA, SEED, SHARD_KEYS, Scale
from .route import Route

CITIES = ["Shanghai", "Beijing", "Shenzhen", "Hangzhou", "Chengdu",
          "Wuhan", "Nanjing", "Suzhou", "Xi'an", "Chongqing"]
CATEGORIES = ["books", "electronics", "home", "sports", "beauty", "food", "toys", "office"]
STATUSES = ["paid", "pending", "cancelled"]
EVENT_TYPES = ["view", "click", "cart", "buy", "refund"]


def generate(scale: Scale, seed: int = SEED) -> dict[str, list[dict[str, Any]]]:
    rng = random.Random(seed)
    customers = []
    for i in range(scale.customers):
        customers.append({
            "customer_id": f"c{i:06d}",
            "name": f"user{i:06d}",
            "city": rng.choice(CITIES),
        })

    products = []
    for i in range(scale.products):
        products.append({
            "product_id": f"p{i:06d}",
            "category": rng.choice(CATEGORIES),
            "price": round(rng.uniform(5, 500), 2),
        })

    customer_ids = [c["customer_id"] for c in customers]
    product_ids = [p["product_id"] for p in products]
    orders = []
    for i in range(scale.orders):
        orders.append({
            "order_id": f"o{i:08d}",
            "customer_id": rng.choice(customer_ids),
            "product_id": rng.choice(product_ids),
            "amount": round(rng.uniform(10, 1000), 2),
            "status": rng.choices(STATUSES, weights=[0.5, 0.3, 0.2], k=1)[0],
            "ts": 1700000000 + i * 7,
        })

    order_ids = [o["order_id"] for o in orders]
    order_items = []
    for i in range(scale.order_items):
        order_items.append({
            "item_id": f"i{i:08d}",
            "order_id": rng.choice(order_ids),
            "product_id": rng.choice(product_ids),
            "qty": rng.randint(1, 5),
            "price": round(rng.uniform(5, 500), 2),
        })

    events = []
    for i in range(scale.events):
        events.append({
            "event_id": f"e{i:08d}",
            "customer_id": rng.choice(customer_ids),
            "event_type": rng.choice(EVENT_TYPES),
            "ts": 1700000000 + i * 11,
        })

    return {
        "customers": customers,
        "orders": orders,
        "order_items": order_items,
        "products": products,
        "events": events,
    }


def keys_by_table(data: dict[str, list[dict[str, Any]]]) -> dict[str, list[Any]]:
    return {
        table: [row[SHARD_KEYS[table]] for row in rows]
        for table, rows in data.items()
    }


def write_shard_files(data: dict[str, list[dict[str, Any]]], route: Route,
                      runtime_dir: str, n_total: int) -> None:
    dirs = [os.path.join(runtime_dir, f"shard_{sid}") for sid in range(n_total)]
    for d in dirs:
        os.makedirs(d, exist_ok=True)
    handles = {}
    try:
        for table in SCHEMA:
            for sid in range(n_total):
                handles[(table, sid)] = open(os.path.join(dirs[sid], f"{table}.jsonl"),
                                             "w", encoding="utf-8")
            key_col = SHARD_KEYS[table]
            for row in data[table]:
                sid = route.shard_for(table, row[key_col])
                if sid >= n_total:
                    raise RuntimeError(f"route returned shard {sid} >= n_total {n_total}")
                handles[(table, sid)].write(
                    json.dumps(row, ensure_ascii=False, separators=(",", ":")) + "\n")
    finally:
        for f in handles.values():
            f.close()


def sqlite_connection(data: dict[str, list[dict[str, Any]]]) -> sqlite3.Connection:
    conn = sqlite3.connect(":memory:")
    for table, cols in SCHEMA.items():
        conn.execute(f"CREATE TABLE {table} ({', '.join(cols)})")
        placeholders = ", ".join("?" for _ in cols)
        conn.executemany(
            f"INSERT INTO {table} VALUES ({placeholders})",
            [[row.get(c) for c in cols] for row in data[table]],
        )
    conn.commit()
    return conn
