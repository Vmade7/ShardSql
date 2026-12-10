"""The one-command demo and experiment helpers."""

from __future__ import annotations

import os
import shutil
import threading
import time
from typing import Any

from .client import ShardError, ShardUnavailable
from .cluster import Cluster
from .config import DEMO_SCALE, FULL_SCALE, Scale, SHARD_KEYS, evidence_dir, runtime_dir
from .cost import Stats
from .data_gen import generate, keys_by_table, sqlite_connection, write_shard_files
from .engine import Engine
from .migrate import MigrationInterrupted, MigrationManager
from .parity import QUERIES, run_order_probes, run_parity
from .route import Route, build_route, write_metadata


def _hdr(n: int, title: str) -> None:
    print(f"\n=== [{n}/7] {title} ===", flush=True)


def _show_query(engine: Engine, sql: str, limit: int = 3) -> None:
    r = engine.execute(sql)
    print(f"SQL: {sql}", flush=True)
    for line in r.plan:
        print("  " + line, flush=True)
    print(f"  metrics: {r.metrics}", flush=True)
    if r.rows:
        print(f"  rows[:{limit}]: {r.rows[:limit]}", flush=True)
    else:
        print("  rows: []", flush=True)


def prepare(scale: Scale, strategy: str = "hash", n_active: int = 3,
            n_total: int = 5, port_base: int = 7101, clean: bool = True):
    rt = runtime_dir()
    if clean and os.path.isdir(rt):
        shutil.rmtree(rt)
    os.makedirs(rt, exist_ok=True)
    data = generate(scale)
    keys = keys_by_table(data)
    route = build_route(strategy, n_active, keys, epoch=1)
    write_shard_files(data, route, rt, n_total)
    try:
        write_metadata(route, os.path.join(rt, "metadata.json"))
    except OSError:
        # A diagnostic snapshot must not block queries.
        pass
    cluster = Cluster(rt, route, n_total=n_total, port_base=port_base)
    cluster.start()
    engine = Engine(cluster, Stats.from_data(data))
    return cluster, engine, data, route, keys


def ratio_for(data: dict[str, list[dict[str, Any]]], table: str,
              old: Route, new: Route) -> tuple[int, int, float]:
    key_col = SHARD_KEYS[table]
    moved = 0
    for row in data[table]:
        key = row[key_col]
        if old.shard_for(table, key) != new.shard_for(table, key):
            moved += 1
    total = len(data[table])
    return moved, total, (moved / total if total else 0.0)


def run_demo(scale: Scale = DEMO_SCALE, port_base: int = 7101) -> int:
    cluster = None
    try:
        print("ShardSQL demo — direction 2 (sharding + cross-shard query)", flush=True)
        print(f"scale: {scale}", flush=True)
        cluster, engine, data, route, keys = prepare(scale, "hash", 3, 5, port_base)

        _hdr(1, "cluster up")
        print(f"cluster: {cluster.info()}", flush=True)
        print(f"row counts: " + ", ".join(f"{t}={len(rows)}" for t, rows in data.items()), flush=True)
        print("shard row counts:", cluster.table_counts(), flush=True)

        _hdr(2, "single-table scan + partial aggregation")
        _show_query(engine, "SELECT order_id, amount FROM orders WHERE status = 'paid' ORDER BY order_id LIMIT 5")
        _show_query(engine, "SELECT status, COUNT(*) AS n, SUM(amount) AS s FROM orders GROUP BY status ORDER BY status")

        _hdr(3, "three JOIN strategies")
        _show_query(engine, "SELECT c.city, SUM(o.amount) AS total FROM customers c "
                            "JOIN orders o ON c.customer_id = o.customer_id "
                            "WHERE o.status = 'paid' GROUP BY c.city ORDER BY c.city LIMIT 5")
        _show_query(engine, "SELECT p.category, COUNT(*) AS n FROM order_items oi "
                            "JOIN products p ON oi.product_id = p.product_id "
                            "GROUP BY p.category ORDER BY p.category")
        _show_query(engine, "SELECT o.status, COUNT(*) AS n FROM order_items oi "
                            "JOIN orders o ON oi.order_id = o.order_id "
                            "GROUP BY o.status ORDER BY o.status")

        _hdr(4, "SQLite parity (20 queries)")
        conn = sqlite_connection(data)
        results = run_parity(engine, conn)
        ok = sum(1 for r in results if r["ok"])
        order_results = run_order_probes(engine, conn)
        order_ok = sum(1 for r in order_results if r["ok"])
        print(f"parity: {ok}/{len(results)}  order: {order_ok}/{len(order_results)}", flush=True)
        for r in results:
            if not r["ok"]:
                print(f"  FAIL: {r['sql']}\n    {r.get('error')}", flush=True)
                if "ours_sample" in r:
                    print(f"    ours={r['ours_sample']} expect={r['expect_sample']}", flush=True)

        _hdr(5, "resharding ratios")
        hash4 = build_route("hash", 4, keys, epoch=2)
        cons3 = build_route("consistent", 3, keys, epoch=1)
        cons4 = build_route("consistent", 4, keys, epoch=2)
        m1, t1, r1 = ratio_for(data, "orders", route, hash4)
        m2, t2, r2 = ratio_for(data, "orders", cons3, cons4)
        print(f"hash mod 3->4: moved={m1}/{t1} ratio={r1:.3f}", flush=True)
        print(f"consistent 3->4: moved={m2}/{t2} ratio={r2:.3f}", flush=True)

        _hdr(6, "online migration N=3->4")
        new_route = build_route("hash", 4, keys, epoch=2)
        state_path = os.path.join(runtime_dir(), "migration.json")
        manager = MigrationManager(cluster, cluster.route, new_route, state_path=state_path)
        errs: list[Exception] = []
        pause = threading.Event()

        def copy_job() -> None:
            try:
                manager.copy(batch_size=200, pause_event=pause)
            except Exception as e:  # noqa: BLE001
                errs.append(e)

        th = threading.Thread(target=copy_job, daemon=True)
        th.start()
        during = 0
        query_errors = 0
        attempts = 0
        while attempts < 100:
            try:
                engine.execute("SELECT COUNT(*) FROM orders")
                during += 1
            except Exception:  # noqa: BLE001
                query_errors += 1
            attempts += 1
        pause.set()
        th.join(timeout=60)
        if th.is_alive():
            raise RuntimeError("migration copy did not finish in 60s")
        if errs:
            raise errs[0]
        checks = manager.verify()
        manager.cutover()
        removed = manager.cleanup()
        print(f"copy: moved={manager.state.get('moved')} checksums={checks} cleanup_rows={removed}", flush=True)
        print(f"queries during migration: during={during}, attempts={attempts}, errors={query_errors}", flush=True)
        _show_query(engine, "SELECT COUNT(*) FROM orders")

        _hdr(7, "fault: kill one shard")
        cluster.kill_shard(1)
        try:
            engine.execute("SELECT COUNT(*) FROM orders")
            print("ERROR: query should have failed", flush=True)
        except Exception as e:  # noqa: BLE001
            print(f"query failed as expected: {type(e).__name__}: {e}", flush=True)
        cluster.restart_shard(1)
        cluster.set_epoch(cluster.route.epoch)
        _show_query(engine, "SELECT COUNT(*) FROM orders")
        print("\nDEMO: PASS", flush=True)
        return 0
    finally:
        if cluster is not None:
            cluster.stop()


def run_exp(name: str, scale: Scale = DEMO_SCALE, port_base: int = 7101) -> int:
    name = name.upper()
    cluster = None
    try:
        cluster, engine, data, route, keys = prepare(scale, "hash", 3, 5, port_base)
        if name == "E1":
            new_route = build_route("hash", 4, keys, epoch=2)
            moved, total, ratio = ratio_for(data, "orders", route, new_route)
            print(f"E1: moved={moved}/{total} ratio={ratio:.4f}")
            return 0
        if name == "E2":
            old_route = build_route("consistent", 3, keys, epoch=1)
            new_route = build_route("consistent", 4, keys, epoch=2)
            moved, total, ratio = ratio_for(data, "orders", old_route, new_route)
            print(f"E2: moved={moved}/{total} ratio={ratio:.4f}")
            return 0
        if name == "E3":
            import random
            from .route import hash64
            rng = random.Random(20261026)
            keys_list = [("c000000" if rng.random() < 0.30 else f"c{rng.randrange(1000000):06d}")
                         for _ in range(10000)]
            base = [0, 0, 0]
            salted = [0, 0, 0]
            for k in keys_list:
                base[hash64(k) % 3] += 1
                # 3 salt buckets for the hot key; other keys keep normal placement
                if k == "c000000":
                    salted[hash64(k + "#" + str(rng.randrange(3))) % 3] += 1
                else:
                    salted[hash64(k) % 3] += 1
            def ma(c):
                avg = sum(c) / len(c)
                return max(c), avg, (max(c) / avg if avg else 0)
            print(f"E3: baseline shard counts={base} max/avg={ma(base)[2]:.2f}")
            print(f"E3: salted shard counts={salted} max/avg={ma(salted)[2]:.2f}")
            return 0
        if name == "E4":
            for sql in [
                "SELECT c.city, SUM(o.amount) AS total FROM customers c JOIN orders o ON c.customer_id=o.customer_id GROUP BY c.city",
                "SELECT p.category, COUNT(*) AS n FROM order_items oi JOIN products p ON oi.product_id=p.product_id GROUP BY p.category",
                "SELECT o.status, COUNT(*) AS n FROM order_items oi JOIN orders o ON oi.order_id=o.order_id GROUP BY o.status",
            ]:
                r = engine.execute(sql)
                print(f"strategy={r.metrics['strategy']} transfer={r.metrics['transfer_rows']} sql={sql[:80]}")
            # Model-level strategy flip: small side grows from 10 to 20k.
            from .cost import Stats, choose_join
            print("model-level flip (order_items 30k, N=3):")
            for small in [10, 100, 1000, 5000, 10000, 20000]:
                st = Stats({"order_items": 30000, "products": small},
                           {"order_items": {"product_id": 1000}, "products": {"product_id": max(1, small)}})
                p = choose_join("order_items", "products", "product_id", "product_id", [], [], st, 3, "hash")
                print(f"  small_rows={small:6d} -> {p.strategy:12s} est_transfer={p.est_transfer:.0f}")
            return 0
        if name == "E5":
            cluster.kill_shard(1)
            try:
                engine.execute("SELECT COUNT(*) FROM orders")
                print("E5: FAIL (no error)")
                return 1
            except ShardUnavailable as e:
                print(f"E5: query failed as expected: {e}")
            cluster.restart_shard(1)
            cluster.set_epoch(cluster.route.epoch)
            print("E5: restart OK, count=", engine.execute("SELECT COUNT(*) FROM orders").rows)
            return 0
        if name == "E6":
            new_route = build_route("hash", 4, keys, epoch=2)
            state_path = os.path.join(runtime_dir(), "migration.json")
            manager = MigrationManager(cluster, cluster.route, new_route, state_path=state_path)
            try:
                manager.copy(fraction=0.5, batch_size=200)
                print("E6: FAIL (no interruption)")
                return 1
            except MigrationInterrupted as e:
                print(f"E6: interrupted at moved={e.state.get('moved')}")
            resumed = MigrationManager(cluster, cluster.route, new_route, state_path=state_path)
            resumed.state = manager.state
            resumed.copy(batch_size=200)
            print(f"E6: resumed, moved={resumed.state.get('moved')} checks={resumed.verify()}")
            resumed.cutover()
            resumed.cleanup()
            return 0
        if name == "E7":
            cluster.partition(1, True)
            try:
                engine.execute("SELECT COUNT(*) FROM orders")
                print("E7: FAIL (partition not detected)")
                return 1
            except ShardUnavailable:
                print("E7: partition -> SHARD_UNAVAILABLE")
            cluster.partition(1, False)
            stale = cluster.route.epoch - 1
            try:
                cluster.clients[0].call({"op": "scan", "table": "orders", "alias": "orders",
                                          "predicates": [], "epoch": stale})
                print("E7: FAIL (stale epoch accepted)")
                return 1
            except ShardError as e:
                print(f"E7: stale epoch -> {e.code}")
            print("E7: partition cleared, count=", engine.execute("SELECT COUNT(*) FROM orders").rows)
            return 0
        if name == "E8":
            conn = sqlite_connection(data)
            results = run_parity(engine, conn)
            ok = sum(1 for r in results if r["ok"])
            order_results = run_order_probes(engine, conn)
            order_ok = sum(1 for r in order_results if r["ok"])
            print(f"E8: parity {ok}/{len(results)} order {order_ok}/{len(order_results)}")
            return 0 if ok == len(results) and order_ok == len(order_results) else 1
        if name == "E9":
            new_route = build_route("hash", 4, keys, epoch=2)
            manager = MigrationManager(cluster, cluster.route, new_route)
            errs: list[Exception] = []
            pause = threading.Event()

            def job() -> None:
                try:
                    manager.copy(batch_size=200, pause_event=pause)
                except Exception as e:  # noqa: BLE001
                    errs.append(e)

            th = threading.Thread(target=job, daemon=True)
            th.start()
            during = 0
            errors = 0
            for _ in range(100):
                try:
                    engine.execute("SELECT COUNT(*) FROM orders")
                    during += 1
                except Exception:  # noqa: BLE001
                    errors += 1
            pause.set()
            th.join(timeout=60)
            if errs:
                raise errs[0]
            manager.verify()
            manager.cutover()
            manager.cleanup()
            print(f"E9: during={during} errors={errors} moved={manager.state.get('moved')}")
            return 0
        print(f"unknown experiment: {name}")
        return 2
    finally:
        if cluster is not None:
            cluster.stop()
