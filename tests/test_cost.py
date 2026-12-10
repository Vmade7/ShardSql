import unittest
from src.cost import Stats, choose_join


class TestCost(unittest.TestCase):
    def setUp(self):
        self.stats = Stats(
            {"customers": 5000, "orders": 100000, "order_items": 300000, "products": 1000},
            {"customers": {"customer_id": 5000}, "orders": {"customer_id": 5000, "order_id": 100000},
             "order_items": {"order_id": 50000, "product_id": 1000},
             "products": {"product_id": 1000}},
        )

    def test_local(self):
        p = choose_join("customers", "orders", "customer_id", "customer_id", [], [], self.stats, 3, "hash")
        self.assertEqual(p.strategy, "local")

    def test_broadcast_small(self):
        p = choose_join("order_items", "products", "product_id", "product_id", [], [], self.stats, 3, "hash")
        self.assertEqual(p.strategy, "broadcast")

    def test_repartition_large(self):
        p = choose_join("order_items", "orders", "order_id", "order_id", [], [], self.stats, 3, "hash")
        self.assertEqual(p.strategy, "repartition")


if __name__ == "__main__":
    unittest.main()
