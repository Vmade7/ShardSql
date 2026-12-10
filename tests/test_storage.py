import os
import tempfile
import unittest
from src.storage import TableStore
from src.expr import Agg, Column


class TestStorage(unittest.TestCase):
    def test_put_scan_aggregate(self):
        d = tempfile.mkdtemp()
        t = TableStore("orders", d)
        t.put({"order_id": "o1", "customer_id": "c1", "product_id": "p1",
               "amount": 100, "status": "paid", "ts": 1})
        t.put({"order_id": "o2", "customer_id": "c2", "product_id": "p2",
               "amount": 200, "status": "pending", "ts": 2})
        rows = t.scan("o", [])
        self.assertEqual(len(rows), 2)
        agg = t.aggregate("o", [Column("status")], [Agg("COUNT", None), Agg("SUM", Column("amount"))], [])
        self.assertEqual(len(agg), 2)
        c = t.checksum()
        self.assertEqual(len(c), 64)


if __name__ == "__main__":
    unittest.main()
