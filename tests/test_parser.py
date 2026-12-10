import unittest
from src.parser import parse_sql
from src.expr import Agg, Column


class TestParser(unittest.TestCase):
    def test_simple(self):
        q = parse_sql("SELECT order_id, amount FROM orders WHERE status='paid' LIMIT 5")
        self.assertEqual(q.from_table.name, "orders")
        self.assertEqual(q.limit, 5)
        self.assertEqual(len(q.select), 2)

    def test_join_and_agg(self):
        q = parse_sql("SELECT c.city, SUM(o.amount) AS total FROM customers c "
                      "JOIN orders o ON c.customer_id=o.customer_id "
                      "WHERE o.status='paid' GROUP BY c.city ORDER BY total DESC LIMIT 3")
        self.assertEqual(len(q.joins), 1)
        self.assertIsInstance(q.select[1].expr, Agg)
        self.assertEqual(q.select[1].alias, "total")
        self.assertEqual(q.group_by[0].name, "city")
        self.assertTrue(q.order_by[0][1])

    def test_in(self):
        q = parse_sql("SELECT order_id FROM orders WHERE status IN ('paid','pending')")
        self.assertEqual(len(q.where.values), 2)


if __name__ == "__main__":
    unittest.main()
