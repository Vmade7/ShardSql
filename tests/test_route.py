import unittest
from src.route import build_route


class TestRoute(unittest.TestCase):
    def test_hash_deterministic(self):
        r = build_route("hash", 3)
        self.assertEqual(r.shard_for("orders", "o1"), r.shard_for("orders", "o1"))
        self.assertTrue(0 <= r.shard_for("orders", "o1") < 3)

    def test_range_counts(self):
        keys = {"orders": [f"o{i:05d}" for i in range(1000)]}
        r = build_route("range", 3, keys)
        counts = [0, 0, 0]
        for k in keys["orders"]:
            counts[r.shard_for("orders", k)] += 1
        self.assertEqual(sum(counts), 1000)
        self.assertTrue(all(c > 200 for c in counts))

    def test_consistent_ratio(self):
        keys = {"orders": [f"o{i:05d}" for i in range(10000)]}
        r3 = build_route("consistent", 3, keys)
        r4 = build_route("consistent", 4, keys)
        moved = sum(1 for k in keys["orders"]
                    if r3.shard_for("orders", k) != r4.shard_for("orders", k))
        self.assertTrue(0.20 <= moved / 10000 <= 0.30, moved / 10000)


if __name__ == "__main__":
    unittest.main()
