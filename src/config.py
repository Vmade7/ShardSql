"""Global configuration for ShardSQL (direction 2 prototype)."""

from __future__ import annotations

import os
from dataclasses import dataclass

SEED = 20261026

SCHEMA: dict[str, list[str]] = {
    "customers": ["customer_id", "name", "city"],
    "orders": ["order_id", "customer_id", "product_id", "amount", "status", "ts"],
    "order_items": ["item_id", "order_id", "product_id", "qty", "price"],
    "products": ["product_id", "category", "price"],
    "events": ["event_id", "customer_id", "event_type", "ts"],
}

PRIMARY_KEYS: dict[str, str] = {
    "customers": "customer_id",
    "orders": "order_id",
    "order_items": "item_id",
    "products": "product_id",
    "events": "event_id",
}

SHARD_KEYS: dict[str, str] = {
    "customers": "customer_id",
    "orders": "customer_id",
    "order_items": "order_id",
    "products": "product_id",
    "events": "customer_id",
}

TABLE_ORDER = ["customers", "orders", "order_items", "products", "events"]


@dataclass(frozen=True)
class Scale:
    customers: int
    orders: int
    order_items: int
    products: int
    events: int

    @property
    def total_rows(self) -> int:
        return self.customers + self.orders + self.order_items + self.products + self.events


DEMO_SCALE = Scale(customers=2000, orders=12000, order_items=30000, products=500, events=6000)
FULL_SCALE = Scale(customers=5000, orders=100000, order_items=300000, products=1000, events=50000)


def project_root() -> str:
    return os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def runtime_dir() -> str:
    return os.path.join(project_root(), "runtime")


def evidence_dir() -> str:
    return os.path.join(project_root(), "evidence")


def port_base() -> int:
    return int(os.environ.get("SHARDSQL_PORT_BASE", "7101"))
